import pytest
import sys

import pandas as pd

if __name__ == "__main__":
	sys.path.append('../openpolicedata')
from openpolicedata import data_loaders, defs, datetime_parser
import pandas as pd

from test_utils import check_result

source = 'Winooski'
table = defs.TableType.TRAFFIC
year = 2019

@pytest.fixture(scope='module')
def row(datasets):
    row = datasets[(datasets['SourceName']==source) & (datasets['TableType']==table) & (datasets['Year']==year)]
    assert len(row)==1
    return row.iloc[0]


@pytest.fixture(scope='module')
def gt_raw(check_for_dataset, row):
    if not check_for_dataset(source, table):
        return None
    
    return pd.read_csv(row['URL'])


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
