from datetime import datetime
from math import ceil, floor
import os
import re
import sys
import time
from urllib.parse import urlparse, urlsplit
import warnings

import pandas as pd

sys.path.append('../openpolicedata')
import openpolicedata as opd
import pytest

import pathlib
import sys
sys.path.append(pathlib.Path(__file__).parent.resolve())
from test_utils import shuffle, user_request_skip, update_outages, check_result

@pytest.fixture(scope='module')
def excel_datasets(remaining_datasets, is_excel):
	return remaining_datasets.loc[is_excel]


@pytest.fixture(scope='module')
def is_zip(excel_datasets):
	def is_zip_with_files(x):
		id  = x['dataset_id']
		return (isinstance(id,list) or pd.notnull(id)) and x['URL'].endswith('.zip') and \
			(isinstance(id,str) or (isinstance(id,dict) and 'files' in id))

	return excel_datasets.apply(is_zip_with_files, axis=1)
	
@pytest.fixture(scope='module')
def is_multi_sheet(excel_datasets, is_zip):
	is_dict = excel_datasets['dataset_id'].apply(lambda x: isinstance(x,dict))
	return is_dict & (~is_zip)

@pytest.fixture(scope='module')
def no_datefield(excel_datasets, is_zip, is_multi_sheet):
	return (~is_zip) & (~is_multi_sheet) & excel_datasets['date_field'].isnull()

@pytest.fixture(scope='module')
def small_datasets(excel_datasets, is_zip, is_multi_sheet, no_datefield):
	is_small = excel_datasets['TableType'].str.contains('COMPLAINTS') | \
		excel_datasets['TableType'].str.contains('SHOOTINGS') | \
		excel_datasets['TableType'].str.contains('USE OF FORCE') | \
		excel_datasets['TableType'].isin([opd.defs.TableType.DISCIPLINARY_RECORDS, opd.defs.TableType.EMPLOYEE, opd.defs.TableType.DEATHS_IN_CUSTODY,
									opd.defs.TableType.LAWSUITS, opd.defs.TableType.POINTING_WEAPON, opd.defs.TableType.VEHICLE_PURSUITS])
	return (~is_zip) & (~is_multi_sheet) & is_small & (~no_datefield)


@pytest.fixture(scope='module')
def large_datasets(is_zip, is_multi_sheet, no_datefield, small_datasets):
	return (~is_zip) & (~is_multi_sheet) & (~no_datefield) & (~small_datasets)


def test_all_datasets_tested(is_zip, is_multi_sheet, no_datefield, small_datasets , large_datasets):
	x = (no_datefield + is_multi_sheet + small_datasets + large_datasets + is_zip)!=1
	numleft = x.sum()
	assert numleft==0, f'{numleft} datasets not used or used more than once'

def test_small_datasets(monkeypatch, excel_datasets, small_datasets, source, start_idx, skip, query={}):
	check_load_for_datasets(monkeypatch, excel_datasets[small_datasets], skip, start_idx, source, query)

def test_large_datasets(monkeypatch, excel_datasets, large_datasets, source, start_idx, skip, query={}):
	check_load_for_datasets(monkeypatch, excel_datasets[large_datasets], skip, start_idx, source, query)

def test_no_datefield_datasets(monkeypatch, excel_datasets, no_datefield, source, start_idx, skip, query={}):
	check_load_for_datasets(monkeypatch, excel_datasets[no_datefield], skip, start_idx, source, query)

def test_multi_sheet_datasets(monkeypatch, excel_datasets, is_multi_sheet, source, start_idx, skip, query={}):
	check_load_for_datasets(monkeypatch, excel_datasets[is_multi_sheet], skip, start_idx, source, query)

def test_load_zip(monkeypatch, excel_datasets, is_zip, source, start_idx, skip, query={}):
	netlocs = excel_datasets[is_zip]['URL'].apply(lambda x: urlsplit(x).netloc)
	unetlocs = netlocs.unique()

	def check_agency(table, row):
		if pd.notnull(row['agency_field']):
			# Verify that correct data was extracted
			srcname = re.sub(r'\s+(county|co)$','', row['SourceName'], flags=re.IGNORECASE).lower()
			if not any(srcname in x.lower() for x in table.table[row['agency_field']].unique()):
				raise NotImplementedError()

	
	day = datetime.now().day
	for k,u in enumerate(unetlocs):
		matches = netlocs==u
		datasets = excel_datasets[is_zip][matches]
		step = min(15, len(datasets))
		offset = day % step
		datasets = datasets.iloc[offset::step]
		print(f'Processing URL {k+1} of {len(unetlocs)}: {u}')
		check_load_for_datasets(monkeypatch, datasets, skip, start_idx, source, query, testfcn=check_agency)


loaded_dfs = {}
read_excel = pd.read_excel
def mock_read_excel(excel_file, *, sheet_name=None):
	sheet_name = sheet_name if sheet_name else 0
	if excel_file in loaded_dfs:
		if sheet_name not in loaded_dfs[excel_file]:
			loaded_dfs[excel_file][sheet_name] = read_excel(excel_file, sheet_name=sheet_name)
	else:
		loaded_dfs.clear()
		loaded_dfs[excel_file] = {}
		loaded_dfs[excel_file][sheet_name] = read_excel(excel_file, sheet_name=sheet_name)

	return loaded_dfs[excel_file][sheet_name].copy()


def check_load_for_datasets(monkeypatch, datasets, skip, start_idx, source, query, testfcn=None):
	caught_exceptions = []
	caught_exceptions_warn = []
	base_sleep_time = 0.1
	outages_file = os.path.join("..","opd-data","outages.csv")
	warn_errors = (opd.exceptions.OPD_DataUnavailableError, opd.exceptions.OPD_SocrataHTTPError, opd.exceptions.OPD_FutureError)
	last_source = None

	monkeypatch.setattr(pd, 'read_excel', mock_read_excel)

	datasets = datasets.reset_index(drop=True)
	for i,row in datasets.iterrows():
		if user_request_skip(datasets, i, skip, start_idx, source, query):
			continue
		
		srcName = row["SourceName"]
		src = opd.Source(srcName, state=row["State"], agency=row["Agency"])
		
		table_type = row["TableType"]
		now = datetime.now().strftime("%d.%b %Y %H:%M:%S")
		print(f"{now} Testing {i+1} of {len(datasets)}: {srcName} {table_type} {row['Year']} table")

		year = row["Year"]

		# Handle cases where URL is required to disambiguate requested dataset
		ds_filter = src.filter(table_type, year)
		url = row['URL'] if len(ds_filter)>1 else None
		id = row['dataset_id'] if len(ds_filter)>1 else None

		try:
			table = src.load(table_type, year, pbar=False, url=url, id=id)
		except opd.exceptions.OPD_MinVersionError as e:
			e.prepend(f"Iteration {i}", srcName, table_type, row["Year"])
			caught_exceptions_warn.append(e)
			continue
		except warn_errors as e:
			e.prepend(f"Iteration {i}", srcName, table_type, row["Year"])
			update_outages(outages_file, row, True, e)
			caught_exceptions_warn.append(e)
			continue
		except (opd.exceptions.OPD_TooManyRequestsError, opd.exceptions.OPD_arcgisAuthInfoError) as e:
			# Catch exceptions related to URLs not functioning
			e.prepend(f"Iteration {i}", srcName, table_type, row["Year"])
			update_outages(outages_file, row, True, e)
			caught_exceptions.append(e)
			continue
		except Exception as e:
			raise
		
		if len(table.table)==0: 
			update_outages(outages_file, row, True, ValueError('Table has 0 rows'))
			continue
		
		update_outages(outages_file, row, False)

		if pd.notnull(row['query']):
			for k,v in opd.data_loaders.data_loader.str2json(row['query']).items():
				assert (table.table[k]==v).all()
				
		if pd.notnull(row['date_field']):
			assert row['date_field'] in table.table
			dt = table.table[row['date_field']]
			if not pd.api.types.is_object_dtype(dt):
				start = dt.quantile(0.5)
				stop = dt.quantile(0.75)
				if isinstance(dt.dtype, pd.PeriodDtype):
					date = [start.year, stop.year]
					matches = ((dt.dt.year >= date[0]) & (dt.dt.year <= date[1]))
				elif pd.api.types.is_datetime64_any_dtype(dt):
					start = start.replace(hour=0, minute=0,second=0,microsecond=0)
					stop = stop.replace(hour=0, minute=0,second=0,microsecond=0)
					date = [start,stop]
					matches = ((dt >= date[0]) & (dt < date[1]+pd.Timedelta(days=1)))
				else:
					raise NotImplementedError()
				total = matches.sum()
				offset = floor(total/4)
				nrows = ceil(total/2)
				t = src.load(table_type, date, pbar=False, url=url, id=id, offset=offset, nrows=nrows)

				df = table.table[matches].iloc[offset:].head(nrows)
				assert len(df)>0
				check_result(t.table, df, row)
			else:
				is_dt = dt.apply(lambda x: isinstance(x,pd.Timestamp) or pd.isnull(x))
				is_nonyear_numeric = dt.apply(lambda x: isinstance(x,str) and x.isdigit() and int(x)>1e4 and int(x)<1e5)
				is_bad_str = dt.apply(lambda x: isinstance(x,str) and (
					re.search(r'^\d{2}\-\d{2}\-\d{2,4}.+#',x) is not None or \
					re.search(r'^\d{1,2}/\d{3,}/\d{2,4}$',x) is not None or \
					'the' in x
				))
				# Check known bad date data
				assert (is_dt | is_nonyear_numeric | is_bad_str).all()
				assert is_dt.any()
				assert (is_nonyear_numeric|is_bad_str).any()
			
		if pd.notnull(row['agency_field']):
			assert row['agency_field'] in table.table

		if testfcn:
			testfcn(table, row)

		# Adding a pause here to prevent issues with requesting from site too frequently
		if last_source!=srcName:
			last_source = srcName
			sleep_time = base_sleep_time
		else:
			time.sleep(sleep_time)
			sleep_time+=base_sleep_time

	if len(caught_exceptions)==1:
		raise caught_exceptions[0]
	elif len(caught_exceptions)>0:
		msg = f"{len(caught_exceptions)} URL errors encountered:\n"
		for e in caught_exceptions:
			msg += "\t" + e.args[0] + "\n"
		raise opd.exceptions.OPD_MultipleErrors(msg)

	for e in caught_exceptions_warn:
		warnings.warn(str(e))
