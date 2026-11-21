import pytest
import sys

import pandas as pd

if __name__ == "__main__":
	sys.path.append('../openpolicedata')
from openpolicedata import data_loaders, defs, datetime_parser
import pandas as pd

from test_utils import check_result

source = 'South Bend'
table = defs.TableType.COMPLAINTS
url = 'https://raw.githubusercontent.com/openpolicedata/opd-datasets/main/data/Indiana_South_Bend_COMPLAINTS_MULTIPLE_HISTORIC.csv'

@pytest.fixture(scope='module')
def row(datasets):
    row = datasets[(datasets['SourceName']==source) & (datasets['TableType']==table) & (datasets['URL']==url)]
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

    return df


@pytest.fixture(scope='module')
def loader(row):
    return data_loaders.Csv(url=row['URL'], date_field=row['date_field'])


def test_load_year(check_for_dataset, gt, row, loader):
    if not check_for_dataset(source, table):
        return

    date = [2019,2020]
    gt = gt[(gt[row['date_field']]>=date[0]) & (gt[row['date_field']]<=date[1])]

    assert len(gt)>0
    
    df = loader.load(date=date)
    check_result(df, gt, row, convert_to_date=False)


def test_load_date_range(check_for_dataset, gt, row, loader):
    if not check_for_dataset(source, table):
        return

    date = ['2017-02-01', '2017-12-08']
    with pytest.raises(ValueError, match=' has been identfied as a year column and cannot be filtered'):
        loader.load(date=date)
