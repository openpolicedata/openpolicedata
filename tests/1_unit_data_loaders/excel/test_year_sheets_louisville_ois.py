import numbers
import numpy as np
import pytest
import re
import sys
import warnings

import pandas as pd

if __name__ == "__main__":
	sys.path.append('../openpolicedata')
from openpolicedata import data_loaders, defs
import pandas as pd

from test_utils import check_result

source = 'Louisville'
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

    dfs = None
    for y in range(2011,2022):
        xl = pd.ExcelFile(row['URL'])
        with warnings.catch_warnings(action='ignore', category=UserWarning):
            # Ignore \site-packages\openpyxl\worksheet\_reader.py:329: UserWarning: Data Validation extension is not supported and will be removed
            df = mock_read_excel(xl, sheet_name=str(y))
        if dfs is None:
            cols = []
            addon = ''
            for c in df.columns:
                if pd.isnull(df[c].iloc[0]):
                    addon = ''
                    cols.append(c)
                else:
                    addon = re.sub(r'\s*info$','',c, flags=re.IGNORECASE) + ': ' if 'Unnamed' not in c else addon
                    cols.append(addon+df[c].iloc[0])

            alt_cols = cols.copy()
            alt_cols[0] = '#'

        df = df.iloc[1:]
        df.columns = alt_cols if df.columns[0]=='#' else cols
        df['Year'] = y
        dfs = pd.concat([dfs, df]) if isinstance(dfs, pd.DataFrame) else df

    dfs['Time of Occurrence'] = dfs['Time of Occurrence'].apply(lambda x: str(x) if pd.notnull(x) and not isinstance(x, numbers.Number) else x)
    
    return dfs


@pytest.fixture(scope='module')
def gt(check_for_dataset, gt_raw, row):
    if not check_for_dataset(source, table):
        return None
    
    df = gt_raw.copy()
    df[row['date_field']] = df[row['date_field']].apply(lambda x: pd.Period(str(x), freq='Y'))

    return df


@pytest.fixture(scope='module')
def loader(row):
    return data_loaders.Excel(url=row['URL'], date_field=row['date_field'])


loaded_dfs = {}
read_excel = pd.read_excel
def mock_read_excel(excel_file, *, sheet_name=None):
    assert sheet_name is not None
    if sheet_name not in loaded_dfs:
        loaded_dfs[sheet_name] = read_excel(excel_file, sheet_name=sheet_name)
    return loaded_dfs[sheet_name].copy()


def process_and_check_load(row, loader, gt, offset, nrows, date=None):
    gt = gt.iloc[offset:]
    gt = gt.head(nrows) if nrows else gt

    assert len(gt)>0

    with warnings.catch_warnings():
        warnings.simplefilter('ignore', UserWarning)
        df = loader.load(date=date, nrows=nrows, offset=offset)

    df['Time of Occurrence'] = df['Time of Occurrence'].apply(lambda x: str(x) if 'datetime' in str(type(x)) else x)

    df = df.fillna(np.nan)  # Ensure NaT and nan do not show up as different
    gt = gt.fillna(np.nan)

    # Handle column name changes when ground truth is loaded
    df = df.dropna(how='all',axis=1)
    gt = gt.dropna(how='all',axis=1)

    df = df[sorted(df.columns)]
    gt = gt[sorted(gt.columns)]

    gt.columns = df.columns

    check_result(df, gt, row)


def test_isfile(loader):
    assert loader.isfile()


def test_get_count(monkeypatch, check_for_dataset, gt, loader):
    if not check_for_dataset(source, table):
        return

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)

    with pytest.warns(UserWarning):
        count = loader.get_count(force=True)
    assert count==len(gt)

@pytest.mark.parametrize('date,agency',[(2025,None), (None,'Agency'), (None,None), (None,None)])
def test_get_count_no_force_error(check_for_dataset, row, date, agency):
    if not check_for_dataset(source, table):
        return

    loader = data_loaders.Excel(url=row['URL'], date_field=row['date_field'])
    with pytest.raises(ValueError, match='requires reading the whole file'):
        loader.get_count(date=date, agency=agency)


@pytest.mark.parametrize('year', [2019, [2019, 2020]])
def test_get_count_year_filter(monkeypatch, check_for_dataset, gt, loader, row, year):
    if not check_for_dataset(source, table):
        return

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    count = loader.get_count(year, force=True)

    year = [year] if not isinstance(year, list) else [y for y in range(year[0],year[1]+1)]
    is_year = gt[row['date_field']].dt.year.isin(year)
    count_gt = is_year.sum()
    assert count_gt!=0, 'Ground truth count should not be 0'
    assert count == count_gt


def test_get_count_year_not_in_data(check_for_dataset, loader):
    if not check_for_dataset(source, table):
        return
    
    count = loader.get_count(2000, force=True)
    assert count == 0


def test_get_count_date_filter(check_for_dataset, loader):
    if not check_for_dataset(source, table):
        return
    
    date = ['2019-06-01','2022-06-01']
    with pytest.raises(ValueError):
        loader.get_count(date, force=True)


@pytest.mark.parametrize('year, agency', [(1900, None), (1900,'test'), ([1900, 1901],'test')])
def test_count_cached(check_for_dataset, loader, year, agency):
    if not check_for_dataset(source, table):
        return
    count = -42 # Actual query will never accidentally equal this number
    date = data_loaders.data_loader._clean_date_input(year)
    loader._last_count = ((date,agency), count)

    assert loader.get_count(year, agency=agency)==count


def test_count_not_cached(monkeypatch, check_for_dataset, loader):
    if not check_for_dataset(source, table):
        return
    count = -42 # Actual query will never accidentally equal this number
    year = 2012
    next_year = year+1
    date = data_loaders.data_loader._clean_date_input(year)
    loader._last_count = ((date,None), count)

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    assert loader.get_count(next_year, force=True)!=count


@pytest.mark.parametrize('date', [None, 2019, [2019, 2020]])
@pytest.mark.parametrize('nrows', [None, 2])
@pytest.mark.parametrize('offset', [0, 1])
def test_load(monkeypatch, check_for_dataset, gt, row, loader, date, nrows, offset):
    if not check_for_dataset(source, table):
        return

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)
    
    gt_date = data_loaders.data_loader._clean_date_input(date)
    if gt_date:
        gt_date = [pd.to_datetime(x) for x in gt_date]
        gt = gt[(gt[row['date_field']]>=str(gt_date[0].year)) & (gt[row['date_field']]<=str(gt_date[1].year))]

    process_and_check_load(row, loader, gt, offset, nrows, date=date)


def test_load_large_nrows_across_sheets(monkeypatch, check_for_dataset, gt, row, loader):
    if not check_for_dataset(source, table):
        return

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)

    nrows = (gt['Year']<=gt['Year'].min()+1).sum() + 1
    offset = 2

    process_and_check_load(row, loader, gt, offset, nrows)


def test_load_large_offset_across_sheets(monkeypatch, check_for_dataset, gt, row, loader):
    if not check_for_dataset(source, table):
        return

    monkeypatch.setattr(pd, 'read_excel', mock_read_excel)

    offset = (gt['Year']<=gt['Year'].min()+1).sum() + 2
    nrows = 10

    process_and_check_load(row, loader, gt, offset, nrows)

def test_format_date_false(check_for_dataset, gt_raw, row, loader):
    if not check_for_dataset(source, table):
        return
    
    df = loader.load(format_date=False)

    df = df.fillna(np.nan)  # Ensure NaT and nan do not show up as different
    gt_raw = gt_raw.fillna(np.nan)

    check_result(df, gt_raw, row, convert_to_date=False)