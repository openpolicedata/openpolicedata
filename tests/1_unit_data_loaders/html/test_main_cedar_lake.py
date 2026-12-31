import pytest
import sys

import pandas as pd

if __name__ == "__main__":
	sys.path.append('../openpolicedata')
from openpolicedata import data_loaders, defs, datetime_parser
import pandas as pd

from test_utils import check_result

source = 'Cedar Lake'
table = defs.TableType.TRAFFIC_CITATIONS
year = 2018

@pytest.fixture(scope='module')
def row(datasets):
    row = datasets[(datasets['SourceName']==source) & (datasets['TableType']==table) & (datasets['Year']==year)]
    assert len(row)==1
    return row.iloc[0]

@pytest.fixture(scope='module')
def monkeymodule():
    with pytest.MonkeyPatch.context() as mp:
        yield mp

loaded_dfs = {}
read_html = pd.read_html
def mock_read_html(url, *args, **kwargs):
    if url not in loaded_dfs:
        loaded_dfs[url] = read_html(url, *args, **kwargs)
    return loaded_dfs[url].copy()


@pytest.fixture(scope='module')
def gt_raw(monkeymodule, check_for_dataset, row):
    if not check_for_dataset(source, table):
        return None

    monkeymodule.setattr(pd, 'read_html', mock_read_html)

    header = {'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36 Edg/126.0.0.0'}
    df = pd.read_html(row['URL'], storage_options=header)[0]

    # Fix Row 994
    df.loc[994, df.columns[-4:]] = df.loc[994, df.columns[1:5]].tolist()
    df.loc[994, df.columns[0:4]] = df.loc[994,'Citation #'].replace('"','').replace('\\','').split(',')

    return df


@pytest.fixture(scope='module')
def gt(check_for_dataset, gt_raw, row):
    if not check_for_dataset(source, table):
        return None
    
    df = gt_raw.copy()
    df[row['date_field']] = datetime_parser.to_datetime(df[row['date_field']], unit="ms")

    return df


@pytest.fixture(scope='module')
def loader(row):
    return data_loaders.Html(url=row['URL'], date_field=row['date_field'])


def test_isfile(loader):
    assert loader.isfile()


def test_get_count(check_for_dataset, gt, loader):
    if not check_for_dataset(source, table):
        return
    
    count = loader.get_count(force=True)
    assert count==len(gt)


@pytest.mark.parametrize('date,agency',[(2025,None), (None,'Agency'), (None,None), (None,None)])
def test_get_count_no_force_error(check_for_dataset, row, date, agency, loader):
    if not check_for_dataset(source, table):
        return

    with pytest.raises(ValueError, match='requires reading the whole file'):
        loader.get_count(date=date, agency=agency)


def test_get_count_year_not_in_data(check_for_dataset, loader):
    if not check_for_dataset(source, table):
        return
    
    count = loader.get_count(3000, force=True)
    assert count == 0


def test_get_count_date_filter(check_for_dataset, gt, row, loader):
    if not check_for_dataset(source, table):
        return
    
    date = ['2018-06-01','2018-07-01']
    dts = [pd.to_datetime(x) for x in date]
    gt = gt[(gt[row['date_field']]>=dts[0]) & (gt[row['date_field']]<dts[1]+pd.Timedelta(days=1))]
    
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


def test_count_not_cached(check_for_dataset, loader):
    if not check_for_dataset(source, table):
        return
    count = -42 # Actual query will never accidentally equal this number
    year = 2012
    next_year = year+1
    date = data_loaders.data_loader._clean_date_input(year)
    loader._last_count = ((date,None), count)
    
    assert loader.get_count(next_year, force=True)!=count


@pytest.mark.parametrize('date', [None, ['2018-06-01','2018-07-01']])
@pytest.mark.parametrize('nrows', [None, 2])
@pytest.mark.parametrize('offset', [0, 1])
def test_load(check_for_dataset, gt, row, loader, date, nrows, offset):
    if not check_for_dataset(source, table):
        return
    
    gt_date = data_loaders.data_loader._clean_date_input(date)
    if gt_date:
        gt_date = [pd.to_datetime(x) for x in gt_date]
        gt = gt[(gt[row['date_field']]>=gt_date[0]) & (gt[row['date_field']]<gt_date[1]+pd.Timedelta(1, unit='D'))]

    gt = gt.iloc[offset:]
    gt = gt.head(nrows) if nrows else gt

    assert len(gt)>0
    
    df = loader.load(date=date, nrows=nrows, offset=offset)
    check_result(df, gt, row)


def test_load_count0_too_big_offset(check_for_dataset, loader):
    if not check_for_dataset(source, table):
        return

    df = loader.load(offset=10_000_000)  # Simulate with offset that is undoubtedly larger than dataset
    assert len(df)==0


def test_get_count_date_range_no_date_field(check_for_dataset, row):
    if not check_for_dataset(source, table):
        return

    loader = data_loaders.Html(url=row['URL'])
    with pytest.raises(ValueError, match='no date field was provided'):
        loader.get_count(['2018-06-01','2018-07-01'], force=True)


def test_load_date_range_no_date_field(check_for_dataset, row):
    if not check_for_dataset(source, table):
        return
    
    loader = data_loaders.Html(url=row['URL'])
    with pytest.raises(ValueError, match='no date field was provided'):
        loader.load(['2018-06-01','2018-07-01'])


def test_format_date_false(check_for_dataset, gt_raw, row, loader):
    if not check_for_dataset(source, table):
        return
    
    df = loader.load(format_date=False)
    check_result(df, gt_raw, row, convert_to_date=False)