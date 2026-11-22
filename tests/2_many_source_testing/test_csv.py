from datetime import datetime
import random
from urllib.parse import urlsplit

import pandas as pd

if __name__ == "__main__":
    import sys
    sys.path.append('../openpolicedata')
import pytest

from openpolicedata import defs

import pathlib
import sys
sys.path.append(pathlib.Path(__file__).parent.resolve())
from test_utils import check_load_for_datasets, user_request_skip

@pytest.fixture(scope='module')
def csv_datasets(remaining_datasets, is_csv):
    keep = [x for x in remaining_datasets.index if x in is_csv[is_csv].index]
    return remaining_datasets.loc[keep]

@pytest.fixture(scope='module')
def zip_datasets(csv_datasets):
    return csv_datasets['URL'].str.endswith('.zip')

@pytest.fixture(scope='module')
def no_datefield(csv_datasets, zip_datasets):
    return (~zip_datasets) & csv_datasets['date_field'].isnull()


@pytest.fixture(scope='module')
def small_datasets(csv_datasets, zip_datasets, no_datefield):
    is_small = csv_datasets['TableType'].str.contains('COMPLAINTS') | \
        csv_datasets['TableType'].str.contains('SHOOTINGS') | \
        csv_datasets['TableType'].str.contains('USE OF FORCE') | \
        csv_datasets['TableType'].isin([defs.TableType.DISCIPLINARY_RECORDS, defs.TableType.EMPLOYEE, defs.TableType.DEATHS_IN_CUSTODY,
                                    defs.TableType.LAWSUITS, defs.TableType.POINTING_WEAPON, defs.TableType.VEHICLE_PURSUITS])
    return (~zip_datasets) & is_small & (~no_datefield)


@pytest.fixture(scope='module')
def large_datasets(zip_datasets, no_datefield, small_datasets):
    return (~zip_datasets) & (~no_datefield) & (~small_datasets)

def test_all_datasets_tested(zip_datasets, no_datefield, small_datasets, large_datasets):
    x = (zip_datasets + no_datefield + small_datasets + large_datasets)!=1
    numleft = x.sum()
    assert numleft==0, f'{numleft} datasets not used or used more than once'


def test_load_zip(csv_datasets, zip_datasets, source, start_idx, skip, query={}):
    netlocs = csv_datasets[zip_datasets]['URL'].apply(lambda x: urlsplit(x).netloc)
    unetlocs = netlocs.unique()
    
    day = datetime.now().day
    for k,u in enumerate(unetlocs):
        matches = netlocs==u
        datasets = csv_datasets[zip_datasets][matches]
        step = min(15, len(datasets))
        offset = day % step
        datasets = datasets.iloc[offset::step]
        print(f'Processing URL {k+1} of {len(unetlocs)}: {u}')
        check_load_for_datasets(datasets,  skip, start_idx, source, query)


def test_load_no_date_field(csv_datasets, no_datefield, source, start_idx, skip, query={}):
    check_load_for_datasets(csv_datasets[no_datefield],  skip, start_idx, source, query, nrows=100)


def test_load_small_dataset_with_datefield(csv_datasets, small_datasets, source, start_idx, skip, query={}):
    nrows = 10000
    def set_date(dataset, src, table_type):
        start = dataset['coverage_start'] + pd.Timedelta(days=1) if dataset['coverage_start']<dataset['coverage_end'] else dataset['coverage_start']
        if dataset['Year']==defs.MULTI and len(src.filter(table_type))==1:
            end = pd.Timestamp(datetime.now()).floor('D')
        else:
            end = dataset['coverage_end'] - pd.Timedelta(days=1) if dataset['coverage_start']<dataset['coverage_end'] else dataset['coverage_end']

        end = min(end, datetime.now().replace(hour=0,minute=0,second=0,microsecond=0))
        return [start, end]
    
    def check_date(dataset, table, date):
        assert len(table.table)<=nrows
        assert table.table[dataset['date_field']].min().tz_localize(None) >= date[0]
        assert table.table[dataset['date_field']].max().tz_localize(None) < date[1]+pd.Timedelta(days=1)
    
    check_load_for_datasets(csv_datasets[small_datasets],  skip, start_idx, source, query, testfcn=check_date, datefcn=set_date, nrows=nrows)


def test_load_large_dataset_with_datefield(csv_datasets, large_datasets, source, start_idx, skip, query={}):
    nrows = 10000
    def set_date(dataset, src, table_type):
        end = dataset['coverage_end'] - pd.Timedelta(days=2) if dataset['coverage_start']<dataset['coverage_end'] - pd.Timedelta(days=1) else dataset['coverage_end']
        end = min(end, datetime.now().replace(hour=0,minute=0,second=0,microsecond=0))
        start = max(dataset['coverage_start'], end - pd.Timedelta(days=30))
        return [start, end]
    
    def check_date(dataset, table, date):
        assert len(table.table)<=nrows
        if isinstance(table.table[dataset['date_field']].dtype, pd.PeriodDtype):
            assert table.table[dataset['date_field']].min().year==date[0].year
            assert table.table[dataset['date_field']].max().year==date[1].year
        else:
            assert table.table[dataset['date_field']].min().tz_localize(None) >= date[0]
            assert table.table[dataset['date_field']].max().tz_localize(None) < date[1]+pd.Timedelta(days=2) # Adding 2 days: 1 to not consider time of day and a 2nd for timezone offsets

    check_load_for_datasets(csv_datasets[large_datasets],  skip, start_idx, source, query, datefcn=set_date, testfcn=check_date, nrows=nrows)


@pytest.mark.veryslow(reason="This is a very slow test that should be run before a major commit.")
def test_load_annual_dataset(csv_datasets, source, start_idx, skip, query={}):
    nrows = 10000
    def set_date(dataset, src, table_type):
        return dataset['Year']
    
    def check_date(dataset, table, date):
        assert len(table.table)<=nrows
        if pd.notnull(dataset['date_field']):
            if table.table[dataset['date_field']].notnull().any():
                if isinstance(table.table[dataset['date_field']].dtype, pd.PeriodDtype):
                    assert table.table[dataset['date_field']].min().year==dataset['Year']
                    assert table.table[dataset['date_field']].max().year==dataset['Year']
                else:
                    # Just checking if this dataset's year is labeled properly
                    # Annual datasets can have bad dates so not checking all values
                    assert (table.table[dataset['date_field']].dt.year==dataset['Year']).any()
        
    annual_datasets = csv_datasets[csv_datasets['Year'].apply(lambda x: not isinstance(x,str))]
    check_load_for_datasets(annual_datasets,  skip, start_idx, source, query, datefcn=set_date, testfcn=check_date, nrows=nrows)
