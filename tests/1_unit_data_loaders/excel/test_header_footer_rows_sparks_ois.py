import pytest
import sys

import pandas as pd

if __name__ == "__main__":
	sys.path.append('../openpolicedata')
from openpolicedata import data_loaders, defs, datetime_parser
import pandas as pd

from test_utils import check_result

source = 'Sparks'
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
    df = mock_read_excel(xl, sheet_name=0)

    col_row = df.iloc[:,0]==row['date_field']
    col_row = col_row[col_row].index[0]
    df.columns = df.iloc[col_row].tolist()
    df = df.iloc[col_row+1:]
    df = df[df[row['date_field']].notnull()]

    return df


@pytest.fixture(scope='module')
def gt(check_for_dataset, gt_raw, row):
    if not check_for_dataset(source, table):
        return None
    
    df = gt_raw.copy()
    df[row['date_field']] = df[row['date_field']].apply(lambda x: pd.Period(str(x)))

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


@pytest.mark.parametrize('date', [None, 2018, [2018, 2019]])
@pytest.mark.parametrize('nrows', [None, 2])
@pytest.mark.parametrize('offset', [0, 1])
def test_load(monkeypatch, check_for_dataset, gt, row, loader, date, nrows, offset):
    if not check_for_dataset(source, table):
        return
    
    gt_date = data_loaders.data_loader._clean_date_input(date)
    if gt_date:
        gt_date = [pd.to_datetime(x) for x in gt_date]
        gt = gt[(gt[row['date_field']]>=str(gt_date[0].year)) & (gt[row['date_field']]<=str(gt_date[1].year))]

    gt = gt.iloc[offset:]
    gt = gt.head(nrows) if nrows else gt

    assert len(gt)>0

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    df = loader.load(date=date, nrows=nrows, offset=offset)
    check_result(df, gt, row)
