from calendar import monthrange
import math
import warnings
import pytest
import sys

if __name__ == "__main__":
	sys.path.append('../openpolicedata')
from openpolicedata import data_loaders, defs, datetime_parser
import pandas as pd

from test_utils import check_result

source = 'Long Beach'
table = defs.TableType.STOPS
url = 'data.longbeach.gov'

csv_date = 'Stop Date'

@pytest.fixture(scope='module')
def row(datasets):
    row = datasets[(datasets['SourceName']==source) & (datasets['TableType']==table) & (datasets['URL']==url)]
    assert len(row)==1
    return row.iloc[0]

@pytest.fixture(scope='module')
def gt_raw(check_for_dataset, row):
    if not check_for_dataset(source, table):
        return None

    df = pd.read_csv('https://data.longbeach.gov/api/explore/v2.1/catalog/datasets/police-stop-data-ripa-copy/exports/csv/?delimiter=%2C&lang=en&timezone=America%2FNew_York&use_labels=true',
                    low_memory=False)
    return df


@pytest.fixture(scope='module')
def gt(check_for_dataset, gt_raw, row):
    if not check_for_dataset(source, table):
        return None
    df = gt_raw.copy()
    df[csv_date] = datetime_parser.to_datetime(df[csv_date])

    return df

@pytest.fixture(scope='module')
def loader(row):
    return data_loaders.Opendatasoft(url=row['URL'], data_set=row['dataset_id'], date_field=row['date_field'])


def test_notfile(loader):
    assert not loader.isfile()


def test_get_count(check_for_dataset, gt, loader):
    if not check_for_dataset(source, table):
        return
    
    assert len(gt)==loader.get_count()


@pytest.mark.parametrize('year', [2022, [2022, 2023]])
def test_get_count_year_filter(check_for_dataset, gt, loader, row, year):
    if not check_for_dataset(source, table):
        return
    
    count = loader.get_count(year)

    year = [year] if not isinstance(year, list) else year
    is_year = gt[csv_date].dt.year.isin(year)
    assert is_year.sum()>0
    assert count == is_year.sum()
    

def test_get_count_date_filter(check_for_dataset, gt, loader):
    if not check_for_dataset(source, table):
        return
    
    date = ['2024-04-01', '2024-04-03']
    gt_date = [pd.to_datetime(d) for d in date]
    gt = gt[(gt[csv_date].dt.date >= gt_date[0].date()) & (gt[csv_date].dt.date <= gt_date[1].date())]
    assert len(gt)>0

    count = loader.get_count(date)
    assert count==len(gt)


@pytest.mark.parametrize('year', [1900, [1900, 1901]])
def test_count_cached(check_for_dataset, loader, year):
    if not check_for_dataset(source, table):
        return
    count = -42 # Actual query will never accidentally equal this number
    date = data_loaders.data_loader._clean_date_input(year)
    loader._last_count = (date, count)

    assert loader.get_count(year)==count


def test_count_not_cached(check_for_dataset, loader):
    if not check_for_dataset(source, table):
        return
    count = -42 # Actual query will never accidentally equal this number
    year = 1900
    next_year = year+1
    date = data_loaders.data_loader._clean_date_input(year)
    loader._last_count = (date, count)

    assert loader.get_count(next_year)!=count


@pytest.mark.parametrize('date', [None, 2025, ['2024-04-01', '2024-04-03']])
@pytest.mark.parametrize('nrows', [None, 2])
@pytest.mark.parametrize('offset', [0, 1])
def test_load(check_for_dataset, gt, row, loader, date, nrows, offset):
    if not check_for_dataset(source, table):
        return

    if date:
        gt_date = data_loaders.data_loader._clean_date_input(date)
        gt = gt[(gt[csv_date].dt.date >= gt_date[0].date()) & (gt[csv_date].dt.date <= gt_date[1].date())]

    gt = gt.iloc[offset:]
    gt = gt.head(nrows) if nrows else gt
    
    df = loader.load(date=date, nrows=nrows, offset=offset, pbar=False)
    gt.columns = df.columns # CSV file has different names than API
    check_result(df, gt, row)


def test_load_large_nrows_query_bug_workaround(check_for_dataset, gt, row, loader):
    if not check_for_dataset(source, table):
        return

    date = 2025
    offset = 1
    nrows = 10000
    gt_date = data_loaders.data_loader._clean_date_input(date)
    gt = gt[(gt[csv_date].dt.date >= gt_date[0].date()) & (gt[csv_date].dt.date <= gt_date[1].date())]

    gt = gt.iloc[offset:]
    gt = gt.head(nrows) if nrows else gt
    
    df = loader.load(date=date, nrows=nrows, offset=offset, pbar=False)
    gt.columns = df.columns # CSV file has different names than API
    check_result(df, gt, row)


def test_load_count0_too_big_offset(check_for_dataset, loader):
    if not check_for_dataset(source, table):
        return
    df = loader.load(offset=10_000_000)  # Simulate with offset that is undoubtedly larger than dataset
    assert len(df)==0


def test_load_count0_date_out_of_range(check_for_dataset, row, loader):
    if not check_for_dataset(source, table):
        return
    date = [row['coverage_start']-pd.Timedelta(days=365*2), row['coverage_start']-pd.Timedelta(days=365)]
    df = loader.load(date=date)  # Simulate with offset that is undoubtedly larger than dataset
    assert len(df)==0
