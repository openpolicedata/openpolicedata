import pytest
import sys

import pandas as pd

if __name__ == "__main__":
	sys.path.append('../openpolicedata')
from openpolicedata import data_loaders, defs, datetime_parser
import pandas as pd

from test_utils import check_result

source = 'Portland'
table = defs.TableType.SHOOTINGS

@pytest.fixture(scope='module')
def row(datasets):
    row = datasets[(datasets['SourceName']==source) & (datasets['TableType']==table)]
    assert len(row)==1
    return row.iloc[0]


@pytest.fixture(scope='module')
def gt_raw(check_for_dataset, row):
    if not check_for_dataset(source, table):
        return None

    headers = {'User-agent' : 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_9_3) AppleWebKit/537.75.14 (KHTML, like Gecko) Version/7.0.3 Safari/7046A194A'}
    xl = pd.ExcelFile(row['URL'], storage_options=headers)
    return mock_read_excel(xl, sheet_name=0)


@pytest.fixture(scope='module')
def gt(check_for_dataset, gt_raw, row):
    if not check_for_dataset(source, table):
        return None
    
    df = gt_raw.copy()
    df[row['date_field']] = datetime_parser.to_datetime(df[row['date_field']], unit="ms")

    return df


@pytest.fixture(scope='module')
def loader(row):
    return data_loaders.Excel(url=row['URL'], date_field=row['date_field'])


loaded_dfs = {}
read_excel = pd.read_excel
def mock_read_excel(excel_file, *, sheet_name=None):
    assert sheet_name==0
    if sheet_name not in loaded_dfs:
        loaded_dfs[sheet_name] = read_excel(excel_file, sheet_name=sheet_name)
    return loaded_dfs[sheet_name].copy()


def test_isfile(loader):
    assert loader.isfile()


def test_get_count(monkeypatch, check_for_dataset, gt, loader):
    if not check_for_dataset(source, table):
        return

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    
    count = loader.get_count(force=True)
    assert count==len(gt)


@pytest.mark.parametrize('date,agency',[(2025,None), (None,'Agency'), (None,None), (None,None)])
def test_get_count_no_force_error(check_for_dataset, row, date, agency):
    if not check_for_dataset(source, table):
        return

    loader = data_loaders.Excel(url=row['URL'], date_field=row['date_field'])
    with pytest.raises(ValueError, match='requires reading the whole file'):
        loader.get_count(date=date, agency=agency)


@pytest.mark.parametrize('year', [2022, [2022, 2023]])
def test_get_count_year_filter(monkeypatch, check_for_dataset, gt, loader, row, year):
    if not check_for_dataset(source, table):
        return

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    count = loader.get_count(year, force=True)

    year = [year] if not isinstance(year, list) else [y for y in range(year[0],year[1]+1)]
    is_year = gt[row['date_field']].dt.year.isin(year)
    count_gt = is_year.sum()
    assert count_gt!=0, 'Ground truth count should not be 0'
    assert count == count_gt


def test_get_count_year_not_in_data(check_for_dataset, loader):
    if not check_for_dataset(source, table):
        return
    
    count = loader.get_count(3000, force=True)
    assert count == 0


def test_get_count_date_filter(monkeypatch, check_for_dataset, gt, row, loader):
    if not check_for_dataset(source, table):
        return
    
    date = ['2021-06-01','2022-06-01']
    dts = [pd.to_datetime(x) for x in date]
    gt = gt[(gt[row['date_field']]>=dts[0]) & (gt[row['date_field']]<dts[1]+pd.Timedelta(days=1))]

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    count = loader.get_count(date, force=True)
    assert len(gt)!=0, 'Ground truth count should not be 0'
    assert count==len(gt)


@pytest.mark.parametrize('year, agency', [(1900, None), (1900,'test'), ([1900, 1901],'test')])
def test_count_cached(check_for_dataset, loader, year, agency):
    if not check_for_dataset(source, table):
        return
    count = -42 # Actual query will never accidentally equal this number
    date = data_loaders.data_loader._clean_date_input(year)
    loader._last_count = ((date,agency), count)

    assert loader.get_count(year, agency=agency)==count


def test_count_not_cached(monkeypatch, check_for_dataset, loader):
    if not check_for_dataset(source, table):
        return
    count = -42 # Actual query will never accidentally equal this number
    year = 2012
    next_year = year+1
    date = data_loaders.data_loader._clean_date_input(year)
    loader._last_count = ((date,None), count)

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    assert loader.get_count(next_year, force=True)!=count


@pytest.mark.parametrize('date', [None, 2022, [2022, 2023]])
@pytest.mark.parametrize('nrows', [None, 2])
@pytest.mark.parametrize('offset', [0, 1])
def test_load(monkeypatch, check_for_dataset, gt, row, loader, date, nrows, offset):
    if not check_for_dataset(source, table):
        return
    
    gt_date = data_loaders.data_loader._clean_date_input(date)
    if gt_date:
        gt_date = [pd.to_datetime(x) for x in gt_date]
        gt = gt[(gt[row['date_field']]>=gt_date[0]) & (gt[row['date_field']]<gt_date[1]+pd.Timedelta(1, unit='D'))]

    gt = gt.iloc[offset:]
    gt = gt.head(nrows) if nrows else gt

    assert len(gt)>0

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    df = loader.load(date=date, nrows=nrows, offset=offset)
    check_result(df, gt, row)


def test_load_count0_too_big_offset(monkeypatch, check_for_dataset, loader):
    if not check_for_dataset(source, table):
        return

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    df = loader.load(offset=10_000_000)  # Simulate with offset that is undoubtedly larger than dataset
    assert len(df)==0


def test_load_count0_date_out_of_range(monkeypatch, check_for_dataset, row, loader):
    if not check_for_dataset(source, table):
        return
    date = [row['coverage_start']-pd.Timedelta(days=365*2), row['coverage_start']-pd.Timedelta(days=365)]

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    df = loader.load(date=date)  # Simulate with offset that is undoubtedly larger than dataset
    assert len(df)==0


@pytest.mark.parametrize('date', [['2017-02-01', '2017-12-08'], ['2017-01-02', '2018-01-01'], ['2017-01-02', '2019-01-01']])
def test_load_date_range(monkeypatch, check_for_dataset, gt, row, loader, date):
    if not check_for_dataset(source, table):
        return
    
    gt_date = data_loaders.data_loader._clean_date_input(date)
    gt = gt[(gt[row['date_field']]>=gt_date[0]) & (gt[row['date_field']]<gt_date[1]+pd.Timedelta(1, unit='D'))] if gt_date else gt

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    df = loader.load(date=date)
    check_result(df, gt, row)


def test_get_count_date_range_no_date_field(monkeypatch, check_for_dataset, row):
    if not check_for_dataset(source, table):
        return

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    loader = data_loaders.Excel(url=row['URL'])
    with pytest.raises(ValueError, match='no date field was provided'):
        loader.get_count(['2022-01-01',2023], force=True)


def test_load_date_range_no_date_field(monkeypatch, check_for_dataset, row):
    if not check_for_dataset(source, table):
        return

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    loader = data_loaders.Excel(url=row['URL'])
    with pytest.raises(ValueError, match='no date field was provided'):
        loader.load(['2022-01-01',2023])


def test_format_date_false(monkeypatch, check_for_dataset, gt_raw, row, loader):
    if not check_for_dataset(source, table):
        return
    
    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    df = loader.load(format_date=False)

    check_result(df, gt_raw, row, convert_to_date=False)