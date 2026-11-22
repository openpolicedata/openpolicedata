from datetime import datetime
import pandas as pd
import pytest
import re

import openpolicedata as opd

subset=['State', 'SourceName', 'TableType','Agency']

def get_datasets(datasets, data_type=None):
	datasets = datasets.drop_duplicates(subset=subset, keep=False)
	if data_type:
		datasets = datasets[datasets['DataType']==data_type]
	datasets = datasets[datasets['Year']==opd.defs.MULTI]
	datasets = datasets[datasets['date_field'].notnull()]
	return datasets.iloc[0]

req_years = [2015, 2018]
dates = pd.DataFrame({"year": [req_years[0], req_years[0], 2016, req_years[-1]], "month": [2, 2, 3, 4], "day": [4, 7, 5, 6]})
df_dates = pd.to_datetime(dates).to_frame()

def test_dates_to_unique_years_date_input():
	years = opd.data_loaders.data_loader._dates_to_unique_years(df_dates.iloc[:,0])
	assert (years==dates['year'].unique()).all()

def test_dates_to_unique_years_year_input():
	years = opd.data_loaders.data_loader._dates_to_unique_years(df_dates.iloc[:,0].dt.year)
	assert (years==dates['year'].unique()).all()

def test_dates_to_unique_years_period_input():
	years = opd.data_loaders.data_loader._dates_to_unique_years(df_dates.iloc[:,0].dt.to_period('M'))
	assert (years==dates['year'].unique()).all()


@pytest.mark.parametrize('req_years',[None, req_years, []])
def test_get_years_api_manual(monkeypatch, datasets, req_years):
	ds = get_datasets(datasets, 'Socrata')
	def mock_count(self, date=None):
		return (dates['year']==date).sum()

	monkeypatch.setattr(opd.data_loaders.socrata.Socrata, 'get_count', mock_count)

	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
	years = src.get_years(ds['TableType'], manual=True, req_years=req_years)

	gt = [x for x in dates['year'].unique() if x in req_years] if req_years is not None else dates['year'].unique()
	assert set(years)==set(gt)


@pytest.mark.parametrize('data_type, module, classname', [['CSV', 'csv_class', 'Csv'], ['Excel','excel', 'Excel']])
def test_get_years_file_manual(monkeypatch, datasets, data_type, module, classname):
	ds = get_datasets(datasets, data_type)

	df = df_dates.copy()
	df.columns = [ds['date_field']]
	def mock_load(self):
		return df

	c = getattr(getattr(opd.data_loaders, module), classname)
	monkeypatch.setattr(c, 'load', mock_load)

	def mock_get_sheets(self):
		return None, False
	monkeypatch.setattr(opd.data_loaders.excel.Excel, '_Excel__get_sheets', mock_get_sheets)

	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
	years = src.get_years(ds['TableType'], manual=True, force=True)

	assert (years==dates['year'].unique()).all()


def test_get_years_use_coverage_with_update(monkeypatch, datasets):
	datasets = datasets[datasets['date_field'].notnull()]
	datasets = datasets[datasets['Year']==opd.defs.MULTI]

	this_year = datetime.now().year
	datasets = datasets[(datasets['coverage_end'].dt.year<this_year) & (datasets['coverage_end'].dt.year>this_year-3)]
	for _,ds in datasets.iterrows():
		src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
		cur_datasets = src.datasets[src.datasets['TableType']==ds['TableType']]
		years = src.get_years(ds['TableType'], use_coverage_only=True)
		if this_year-3<max(years)<this_year and not (cur_datasets['Year']==max(years)).any():
			try:
				c = src._Source__get_loader(ds["DataType"], ds['URL'], ds['query'], dataset=ds["dataset_id"], date_field=ds['date_field'])
				break
			except:
				continue
	else:
		# None found
		return

	def mock_get_years(*args, **kwargs):
		return [this_year]
	
	class_name = re.sub(r'\s+object.*', '', str(c)[1:])
	class_obj = eval(class_name.replace('openpolicedata','opd'))
	monkeypatch.setattr(class_obj, 'get_years', mock_get_years)

	gt = src.get_years(ds['TableType'], use_coverage_only=True)
	assert gt[-1]!=this_year, 'use_coverage_only did not work or logic for selecting dataset failed'
	while gt[-1]<this_year:
		gt.append(gt[-1]+1)
	years = src.get_years(ds['TableType'])

	assert years==gt

def test_get_years_use_coverage_with_update_req_years(monkeypatch, datasets):
	datasets = datasets[datasets['date_field'].notnull()]
	datasets = datasets[datasets['Year']==opd.defs.MULTI]

	this_year = datetime.now().year
	datasets = datasets[datasets['coverage_end'].dt.year==this_year-2]
	for _,ds in datasets.iterrows():
		src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
		cur_datasets = src.datasets[src.datasets['TableType']==ds['TableType']]
		years = src.get_years(ds['TableType'], use_coverage_only=True)
		if this_year-3<max(years)<this_year and not (cur_datasets['Year']==max(years)).any():
			try:
				c = src._Source__get_loader(ds["DataType"], ds['URL'], ds['query'], dataset=ds["dataset_id"], date_field=ds['date_field'])
				break
			except:
				continue
	else:
		# None found
		return

	def mock_get_years(*args, **kwargs):
		return [this_year]
	
	class_name = re.sub(r'\s+object.*', '', str(c)[1:])
	class_obj = eval(class_name.replace('openpolicedata','opd'))
	monkeypatch.setattr(class_obj, 'get_years', mock_get_years)

	gt = src.get_years(ds['TableType'], use_coverage_only=True)
	assert gt[-1]<this_year-1, 'use_coverage_only did not work or logic for selecting dataset failed'
	while gt[-1]<this_year:
		gt.append(gt[-1]+1)
	gt = [gt[0], gt[-1]]
	years = src.get_years(ds['TableType'], req_years=gt)

	assert years==gt


def test_get_years_multiple_multiyear(monkeypatch, datasets):
	datasets = datasets[datasets['date_field'].notnull()]
	datasets = datasets[datasets['Year']==opd.defs.MULTI]
	datasets = datasets[datasets.duplicated(subset=subset, keep=False)]
	if len(datasets)==0:
		return # Not matching datasets found
	ds = datasets.iloc[0]

	matches = (datasets[subset] == ds[subset]).all(axis=1)
	nmatches = matches.sum()

	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])

	all_datasets = src.datasets[src.datasets['TableType']==ds['TableType']]
	annual = all_datasets[all_datasets['Year'].apply(lambda x: isinstance(x,int))]
	gt_years = list(annual['Year'])

	c = src._Source__get_loader(ds["DataType"], ds['URL'], ds['query'], dataset=ds["dataset_id"], date_field=ds['date_field'])

	y = datetime.now().year
	years = []
	for k in range(nmatches):
		years.append([y,y-1])
		y-=2

	gt_years.extend([x for y in years for x in y])
	gt_years.sort()

	def mock_get_years(*args, **kwargs):
		return years.pop()

	class_name = re.sub(r'\s+object.*', '', str(c)[1:])
	class_obj = eval(class_name.replace('openpolicedata','opd'))
	monkeypatch.setattr(class_obj, 'get_years', mock_get_years)

	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
	years = src.get_years(ds['TableType'], manual=True, force=True)
	
	assert years==gt_years


def test_get_years_multiple_multiyear_coverage_only(datasets):
	datasets = datasets[datasets['date_field'].notnull()]
	datasets = datasets[datasets['Year']==opd.defs.MULTI]
	datasets = datasets[datasets.duplicated(subset=subset, keep=False)]
	if len(datasets)==0:
		return # Not matching datasets found
	ds = datasets.iloc[0]

	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])

	all_datasets = src.datasets[src.datasets['TableType']==ds['TableType']]
	is_annual = all_datasets['Year'].apply(lambda x: isinstance(x,int))
	annual = all_datasets[is_annual]
	multi = all_datasets[~is_annual]
	gt_years = set(annual['Year'])

	years = src.get_years(ds['TableType'], use_coverage_only=True)

	for k in range(len(multi)):
		gt_years.update(range(multi.iloc[k]['coverage_start'].year, multi.iloc[k]['coverage_end'].year+1))
	gt_years = list(gt_years)
	gt_years.sort()
	
	assert years==gt_years


def test_get_years_multiyear_and_annual(monkeypatch, datasets):
	datasets = datasets[datasets['date_field'].notnull()]
	multi = datasets[datasets['Year']==opd.defs.MULTI]
	annual = datasets[datasets['Year'].apply(lambda x: isinstance(x,int))]
	for _,ds in multi.iterrows():
		matches = (annual[subset] == ds[subset]).all(axis=1)
		if matches.any():
			src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
			try:
				c = src._Source__get_loader(ds["DataType"], ds['URL'], ds['query'], dataset=ds["dataset_id"], date_field=ds['date_field'])
				break
			except:
				# There is an issue with this dataset
				continue
	else:
		return # None found
	
	gt_years = list(annual.loc[matches, 'Year'])

	matches = (multi[subset] == ds[subset]).all(axis=1)
	nmatches = matches.sum()

	years = []
	for k in range(nmatches):
		years.append([k*2, k*2+1])

	gt_years.extend([x for y in years for x in y])
	gt_years.sort()

	def mock_get_years(*args, **kwargs):
		return years.pop()

	class_name = re.sub(r'\s+object.*', '', str(c)[1:])
	class_obj = eval(class_name.replace('openpolicedata','opd'))
	monkeypatch.setattr(class_obj, 'get_years', mock_get_years)

	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
	years = src.get_years(ds['TableType'], manual=True, force=True)
	
	assert years==gt_years


def test_get_years_multiyear_and_annual_coverage_only(datasets):
	datasets = datasets[datasets['date_field'].notnull()]
	multi = datasets[datasets['Year']==opd.defs.MULTI]
	annual = datasets[datasets['Year'].apply(lambda x: isinstance(x,int))]
	for _,ds in multi.iterrows():
		matches = (annual[subset] == ds[subset]).all(axis=1)
		if matches.any():
			break
	else:
		return # None found

	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])

	all_datasets = src.datasets[src.datasets['TableType']==ds['TableType']]
	is_annual = all_datasets['Year'].apply(lambda x: isinstance(x,int))
	annual = all_datasets[is_annual]
	multi = all_datasets[~is_annual]
	gt_years = set(annual['Year'])

	years = src.get_years(ds['TableType'], use_coverage_only=True)

	for k in range(len(multi)):
		gt_years.update(range(multi.iloc[k]['coverage_start'].year, multi.iloc[k]['coverage_end'].year+1))
	gt_years = list(gt_years)
	gt_years.sort()
	
	assert years==gt_years


@pytest.mark.parametrize('data_type, module, classname', [['CSV', 'csv_class', 'Csv'], ['Excel','excel', 'Excel']])
def test_get_years_file_manual_combined_dataset(monkeypatch, datasets, data_type, module, classname):
	datasets = datasets.drop_duplicates(subset=subset, keep=False)
	datasets = datasets[datasets['DataType']==data_type]
	datasets = datasets[datasets['Year']==opd.defs.MULTI]
	datasets = datasets[datasets['date_field'].notnull()]
	for _,ds in datasets.iterrows():
		id = opd.dataset_id.expand(ds['dataset_id'])
		if opd.dataset_id.is_combined_dataset(id):
			break
	else:
		# No combined datasets matching criteria
		return

	raise NotImplementedError('No dataset yet meets the above criteria')
	df = df_dates.copy()
	df.columns = [ds['date_field']]
	def mock_load(self):
		return df

	c = getattr(getattr(opd.data_loaders, module), classname)
	monkeypatch.setattr(c, 'load', mock_load)

	def mock_get_sheets(self):
		return None, False
	monkeypatch.setattr(opd.data_loaders.excel.Excel, '_Excel__get_sheets', mock_get_sheets)

	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
	years = src.get_years(ds['TableType'], manual=True, force=True)

	assert (years==dates['year'].unique()).all()


def test_get_years_file_manual_excel_date_sheets(monkeypatch, datasets):
	ds = get_datasets(datasets, 'Excel')

	def mock_get_sheets(self):
		return {x:None for x in dates['year'].unique()}, True
	monkeypatch.setattr(opd.data_loaders.excel.Excel, '_Excel__get_sheets', mock_get_sheets)

	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
	years = src.get_years(ds['TableType'], manual=True)

	assert (years==dates['year'].unique()).all()


@pytest.mark.parametrize('data_type', ['CSV', 'Excel'])
def test_get_years_file_manual_no_force(monkeypatch, datasets, data_type):
	ds = get_datasets(datasets, data_type)

	df = df_dates.copy()
	df.columns = [ds['date_field']]

	def mock_get_sheets(self):
		return None, False
	monkeypatch.setattr(opd.data_loaders.excel.Excel, '_Excel__get_sheets', mock_get_sheets)

	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
	with pytest.raises(ValueError):
		src.get_years(ds['TableType'], manual=True)


@pytest.mark.parametrize('manual',[False, True])
@pytest.mark.parametrize('use_coverage_only',[False, True])
def test_get_years_annual_datasets_only(datasets, manual, use_coverage_only):
	unique_datasets = datasets.drop_duplicates(subset=subset)

	ds_single = []
	for _,ds in unique_datasets.iterrows():
		if isinstance(ds['Year'],int):
			matches = (datasets[subset] == ds[subset]).all(axis=1)
			if matches.sum()>1:
				break
			else:
				ds_single = ds
	else:
		if len(ds_single)>0:
			ds = ds_single
		else:
			return
				
	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
	years = src.get_years(ds['TableType'], manual=manual, use_coverage_only=use_coverage_only)

	matches = (datasets[subset] == ds[subset]).all(axis=1)
	assert years==datasets.loc[matches,'Year'].tolist()


def test_get_years_datasets_input(datasets):
	unique_datasets = datasets.drop_duplicates(subset=subset)

	ds_single = []
	for _,ds in unique_datasets.iterrows():
		if isinstance(ds['Year'],int):
			matches = (datasets[subset] == ds[subset]).all(axis=1)
			if matches.sum()>1:
				break
			else:
				ds_single = ds
	else:
		if len(ds_single)>0:
			ds = ds_single
		else:
			return
				
	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
	gt = src.get_years(ds['TableType'], use_coverage_only=True)
	years_remove = gt.pop(0)
	datasets = datasets[(datasets[subset] == ds[subset]).all(axis=1)]
	years = src.get_years(ds['TableType'], use_coverage_only=True, datasets=datasets[datasets['Year']!=years_remove])

	assert years==gt


def test_get_years_year_datasets_only_req_years(datasets):
	unique_datasets = datasets.drop_duplicates(subset=subset)

	ds_single = []
	for _,ds in unique_datasets.iterrows():
		if isinstance(ds['Year'],int):
			matches = (datasets[subset] == ds[subset]).all(axis=1)
			if matches.sum()>1:
				break
			else:
				ds_single = ds
	else:
		if len(ds_single)>0:
			ds = ds_single
		else:
			return
				
	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
	years_all = src.get_years(ds['TableType'])

	req_years_avail = years_all if len(years_all)<=1 else years_all[1:]
	req_years = req_years_avail.copy()
	req_years.append(3000)
	years = src.get_years(ds['TableType'], req_years=req_years)

	assert years==req_years_avail


def test_get_years_NA(datasets):
	ds = datasets[datasets['Year']==opd.defs.NA]
	if len(ds)==0:
		return

	ds = ds.iloc[0]

	src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
	years = src.get_years(ds['TableType'])
	assert years==[opd.defs.NA]


def test_min_version_fail(datasets):
	datasets_has_min_ver = datasets[datasets['min_version'].notnull()]
	single_ds = []
	for _,ds in datasets_has_min_ver.iterrows():
		try:
			opd.data._check_version(ds)
		except:
			matches = (datasets[subset] == ds[subset]).all(axis=1)
			if matches.sum()==1:
				single_ds = ds
			else:
				src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
				for _,row in datasets[matches].iterrows():
					try:
						opd.data._check_version(row)
						break
					except:
						pass
				else:
					break
	else:
		if len(single_ds)==0:
			return  # Not matching dataset found
		ds = single_ds  # Prefer multiple failing datasets but will take single if it's the only one

	with pytest.raises((opd.exceptions.OPD_FutureError, opd.exceptions.OPD_MinVersionError)):
		src.get_years(ds['TableType'], use_coverage_only=True)


def test_min_version_fail_with_passing_datasets(datasets):
	datasets_has_min_ver = datasets[datasets['min_version'].notnull()]
	for _,ds in datasets_has_min_ver.iterrows():
		try:
			opd.data._check_version(ds)
		except:
			matches = (datasets[subset] == ds[subset]).all(axis=1)
			if matches.sum()>1:
				gt = []
				src = opd.Source(ds['SourceName'], state=ds['State'], agency=ds['Agency'])
				for _,row in datasets[matches].iterrows():
					try:
						opd.data._check_version(row)
						gt.extend(src.get_years(ds['TableType'], datasets=row.to_frame().T, use_coverage_only=True))
					except:
						pass
				if len(gt)>0: # At least non failing dataset found
					break
	else:
		return  # Not matching dataset found

	years = src.get_years(ds['TableType'], use_coverage_only=True)  # This should not throw an error
	gt.sort()
	assert years==gt