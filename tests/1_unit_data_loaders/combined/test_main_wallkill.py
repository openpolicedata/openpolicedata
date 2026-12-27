import warnings

import pytest
import sys

import pandas as pd

if __name__ == "__main__":
	sys.path.append('../openpolicedata')
from openpolicedata import data_loaders, defs, datetime_parser, dataset_id
import pandas as pd

from test_utils import check_result

source = 'Wallkill'
table = defs.TableType.STOPS
year = 2016

@pytest.fixture(scope='module')
def row(datasets):
    row = datasets[(datasets['SourceName']==source) & (datasets['TableType']==table) & (datasets['Year']==year)]
    assert len(row)==1
    return row.iloc[0]


@pytest.fixture(scope='module')
def monkeymodule():
    with pytest.MonkeyPatch.context() as mp:
        yield mp


@pytest.fixture(scope='module')
def gt_raw(monkeymodule, check_for_dataset, row):
    if not check_for_dataset(source, table):
        return None

    monkeymodule.setattr(pd, 'ExcelFile', MockExcelFileFcn)
    monkeymodule.setattr(pd, 'read_excel', mock_read_excel)

    dataset = dataset_id.expand(row['dataset_id'])
    dfs = []
    headers = {'User-agent' : 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_9_3) AppleWebKit/537.75.14 (KHTML, like Gecko) Version/7.0.3 Safari/7046A194A'}
    for d in dataset:
        xl = pd.ExcelFile(row['URL']+'/'+d['url'], storage_options=headers)
        df = pd.read_excel(xl)
        null = df.isnull().all()
        if null.any():
            df = df.loc[:,:null[null].index[0]].iloc[:,:-1]
        dfs.append(df)

    return pd.concat(dfs, ignore_index=True)


@pytest.fixture(scope='module')
def gt(check_for_dataset, gt_raw, row):
    if not check_for_dataset(source, table):
        return None
    
    df = gt_raw.copy()
    df[row['date_field']] = datetime_parser.to_datetime(df[row['date_field']], unit="ms", ignore_errors=True)

    return df


@pytest.fixture(scope='module')
def loader(row):
    dataset = dataset_id.expand(row['dataset_id'])
    return data_loaders.CombinedDataset(data_loaders.Excel, url=row['URL'], date_field=row['date_field'], datasets=dataset)

excel_files = {}

class MockExcelFile(pd.ExcelFile):
    def __init__(self, path_or_buffer, *args, **kwargs):
        super().__init__(path_or_buffer, *args, **kwargs)

        self.url = path_or_buffer

# TODO: Rather than call ExcelFile call the same function that Excel class calls

def MockExcelFileFcn(path_or_buffer, *args, **kwargs):
    if path_or_buffer not in excel_files:
        excel_files[path_or_buffer] = MockExcelFile(path_or_buffer, *args, **kwargs)
    return excel_files[path_or_buffer]


loaded_dfs = {}
read_excel = pd.read_excel
def mock_read_excel(excel_file, *, sheet_name=0):
    if excel_file.url not in loaded_dfs:
        loaded_dfs[excel_file.url] = {}
    if sheet_name not in loaded_dfs[excel_file.url]:
        loaded_dfs[excel_file.url][sheet_name] = read_excel(excel_file, sheet_name=sheet_name)
    return loaded_dfs[excel_file.url][sheet_name].copy()


def test_isfile(loader):
    assert loader.isfile()


def test_get_count(check_for_dataset, gt, loader):
    if not check_for_dataset(source, table):
        return
    
    count = loader.get_count(force=True)
    assert count==len(gt)


@pytest.mark.parametrize('date,agency',[(2025,None), (None,'Agency'), (None,None), (None,None)])
def test_get_count_no_force_error(check_for_dataset, date, agency, loader):
    if not check_for_dataset(source, table):
        return

    with pytest.raises(ValueError, match='requires reading the whole file'):
        loader.get_count(date=date, agency=agency)


def test_get_count_date_filter(check_for_dataset, gt, row, loader):
    if not check_for_dataset(source, table):
        return
    
    date = ['2016-06-01','2016-08-01']
    dts = [pd.to_datetime(x) for x in date]
    gt = gt[gt[row['date_field']].apply(lambda x: isinstance(x,pd.Timestamp))]
    gt = gt[(gt[row['date_field']]>=dts[0]) & (gt[row['date_field']]<dts[1]+pd.Timedelta(days=1))]

    with pytest.warns(UserWarning):
        count = loader.get_count(date, force=True)
    assert len(gt)!=0, 'Ground truth count should not be 0'
    assert count==len(gt)


@pytest.mark.parametrize('year, agency', [(1900, None), (1900,'test'), ([1900, 1901],'test')])
def test_count_cached(check_for_dataset, loader, year, agency):
    if not check_for_dataset(source, table):
        return
    count = -42 # Actual query will never accidentally equal this number
    date = data_loaders.data_loader._clean_date_input(year)
    for x in loader.loaders:
        x._last_count = ((date,agency), count)

    assert loader.get_count(year, agency=agency)==count*len(loader.loaders)


def test_count_not_cached(check_for_dataset, loader):
    if not check_for_dataset(source, table):
        return
    count = -42 # Actual query will never accidentally equal this number
    year = 2012
    next_year = year+1
    date = data_loaders.data_loader._clean_date_input(year)
    for x in loader.loaders:
        x._last_count = ((date,None), count)

    with pytest.warns(UserWarning):
        assert loader.get_count(next_year, force=True)!=count*len(loader.loaders)


@pytest.mark.parametrize('date', [None, ['2016-06-01','2016-08-01']])
@pytest.mark.parametrize('nrows', [None, 2])
@pytest.mark.parametrize('offset', [0, 1])
def test_load(check_for_dataset, gt, row, loader, date, nrows, offset):
    if not check_for_dataset(source, table):
        return
    
    gt_date = data_loaders.data_loader._clean_date_input(date)
    if gt_date:
        gt_date = [pd.to_datetime(x) for x in gt_date]
        gt = gt.copy()
        gt.loc[gt[row['date_field']].apply(lambda x: not isinstance(x,pd.Timestamp)), row['date_field']] = pd.NaT
        gt = gt[(gt[row['date_field']]>=gt_date[0]) & (gt[row['date_field']]<gt_date[1]+pd.Timedelta(1, unit='D'))]

    gt = gt.iloc[offset:]
    gt = gt.head(nrows) if nrows else gt

    assert len(gt)>0

    with warnings.catch_warnings():
        warnings.simplefilter("ignore")
        df = loader.load(date=date, nrows=nrows, offset=offset, pbar=False)

    check_result(df, gt, row, convert_to_date=False)


def test_offset_in_second_file(check_for_dataset, gt, row, loader):
    if not check_for_dataset(source, table):
        return

    lens = [len(x[0]) for x in loaded_dfs.values()]
    offset = lens[0]+1
    nrows = lens[1]
    gt = gt.iloc[offset:]
    gt = gt.head(nrows) if nrows else gt

    assert len(gt)>0

    df = loader.load(nrows=nrows, offset=offset, pbar=False)
    check_result(df, gt, row, convert_to_date=False)