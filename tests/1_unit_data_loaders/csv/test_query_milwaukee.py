import io
import json
import pytest
import requests
import sys

import pandas as pd

if __name__ == "__main__":
	sys.path.append('../openpolicedata')
from openpolicedata import data_loaders, defs, datetime_parser
import pandas as pd

from test_utils import check_result

source = 'Milwaukee'
table = defs.TableType.COMPLAINTS

def str2json(json_str):
	if pd.isnull(json_str):
		return {}
	elif isinstance(json_str, dict):
		return json_str
	# Remove any curly quotes
	json_str = json_str.replace('“','"').replace('”','"')
	return json.loads(json_str)

@pytest.fixture(scope='module')
def row(datasets):
    row = datasets[(datasets['SourceName']==source) & (datasets['TableType']==table)]
    assert len(row)==1
    return row.iloc[0]


@pytest.fixture(scope='module')
def gt(check_for_dataset, row):
    if not check_for_dataset(source, table):
        return None

    with requests.get(row['URL']) as resp:
        df = pd.read_csv(io.StringIO(resp.text), encoding_errors='surrogateescape')

    columns = list(df.columns)
    columns[0] = 'id'
    df.columns = columns

    df.loc[df[row['date_field']]=='MISSING DATE', row['date_field']] = pd.NaT
    bad_dates = df[row['date_field']].apply(lambda x: isinstance(x,str) and x.count('/')==1)
    df.loc[bad_dates, row['date_field']] = df.loc[bad_dates, row['date_field']].apply(lambda x: x[:x.find('/')+1]+x[x.find('/')+1:-4]+'/'+x[-4:])
    df[row['date_field']] = pd.to_datetime(df[row['date_field']], unit="ms")

    query = str2json(row['query'])
    key = list(query.keys())[0]
    df = df[df[key]==query[key]].reset_index(drop=True)

    return df


@pytest.fixture(scope='module')
def loader(row):
    return data_loaders.Csv(url=row['URL'], date_field=row['date_field'], query=row['query'])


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
