import warnings

import pytest
import sys

import pandas as pd

if __name__ == "__main__":
	sys.path.append('../openpolicedata')
from openpolicedata import data_loaders, defs, datetime_parser
import pandas as pd

from test_utils import check_result

source = 'Norwich'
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
    with warnings.catch_warnings():
        warnings.simplefilter('ignore', pd.errors.Pandas4Warning)
        xl = pd.ExcelFile(row['URL'], storage_options=headers)
    
    df = mock_read_excel(xl, sheet_name=0)
    df.columns = df.iloc[0].tolist()

    df = df.dropna(how='all',axis=0)
    df = df[df['Event #']!='Event #']
    df = df[df['Event #'].apply(lambda x: not isinstance(x,str) or 'Shootings' not in x)]
    df = df[df['Call Type']!='NONE'].reset_index(drop=True)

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
    return data_loaders.Excel(url=row['URL'], date_field=row['date_field'])


loaded_dfs = {}
read_excel = pd.read_excel
def mock_read_excel(excel_file, *, sheet_name=None):
    assert sheet_name==0
    if sheet_name not in loaded_dfs:
        loaded_dfs[sheet_name] = read_excel(excel_file, sheet_name=sheet_name)
    return loaded_dfs[sheet_name].copy()


@pytest.mark.parametrize('date', [None, [2014, 2018]])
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