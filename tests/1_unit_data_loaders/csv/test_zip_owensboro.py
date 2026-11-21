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

source = 'Owensboro'
table = defs.TableType.STOPS

@pytest.fixture(scope='module')
def row(datasets):
    row = datasets[(datasets['SourceName']==source) & (datasets['TableType']==table)]
    assert len(row)==1
    return row.iloc[0]


@pytest.fixture(scope='module')
def gt_raw(check_for_dataset, row):
    if not check_for_dataset(source, table):
        return None

    r = requests.get(row['URL'], stream=True)
    r.raise_for_status()

    b = BytesIO()
    block_size = 1048576
    for data in r.iter_content(block_size):
        b.write(data)
    r.close()

    b.seek(0)

    with ZipFile(b, 'r') as z:
        zip_data = z.read(z.namelist()[0])
    b.close()

    zip_bytes_io = BytesIO(zip_data)
    
    return pd.read_csv(zip_bytes_io, encoding_errors='surrogateescape')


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


def test_count(check_for_dataset, gt, loader):
    if not check_for_dataset(source, table):
        return

    count = loader.get_count(force=True)
    assert count==len(gt)


def test_load(check_for_dataset, gt, row, loader):
    if not check_for_dataset(source, table):
        return

    assert len(gt)>0
    
    df = loader.load()
    check_result(df, gt, row)
