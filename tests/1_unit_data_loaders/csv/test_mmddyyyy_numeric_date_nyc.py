from io import BytesIO
import pytest
import requests
import sys
from zipfile import ZipFile

import pandas as pd

if __name__ == "__main__":
	sys.path.append('../openpolicedata')
from openpolicedata import data_loaders, defs, datetime_parser
import pandas as pd

from test_utils import check_result

source = 'New York City'
table = defs.TableType.PEDESTRIAN_STOPS
year = 2016

@pytest.fixture(scope='module')
def row(datasets):
    row = datasets[(datasets['SourceName']==source) & (datasets['TableType']==table) & (datasets['Year']==year)]
    assert len(row)==1
    return row.iloc[0]


@pytest.fixture(scope='module')
def gt_raw(check_for_dataset, row):
    if not check_for_dataset(source, table):
        return None

    headers = {'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_11_5) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/50.0.2661.102 Safari/537.36'}
    return pd.read_csv(row['URL'], encoding_errors='surrogateescape', storage_options=headers)


@pytest.fixture(scope='module')
def gt(check_for_dataset, gt_raw, row):
    if not check_for_dataset(source, table):
        return None
    
    df = gt_raw.copy()
    df[row['date_field']] = datetime_parser.to_datetime(df[row['date_field']], unit="ms")

    return df


@pytest.fixture(scope='module')
def loader(row):
    return data_loaders.Csv(url=row['URL'], date_field=row['date_field'])


def test_load(check_for_dataset, gt, row, loader):
    if not check_for_dataset(source, table):
        return

    assert len(gt)>0
    
    df = loader.load()
    check_result(df, gt, row)
