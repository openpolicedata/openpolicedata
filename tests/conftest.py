import pytest
import warnings
from test_utils import get_datasets, get_outage_datasets, get_remaining_datasets

def pytest_addoption(parser):
    parser.addoption(
        "--runslow", action="store_true", default=False, help="run very slow tests"
    )
    parser.addoption(
        "--csvfile", action="store", default=None, help="Replace default opd_source_table.csv with an updated one for testing"
    )
    parser.addoption(
        "--source", action="store", default=None, help="Only test datasets from this source"
    )
    parser.addoption("--datatype", default=None, help="Type of data")
    parser.addoption(
        "--start", action="store", default=0, help="Start at this index when looping over datasets"
    )
    parser.addoption(
        "--skip", action="store", default=None, help="Comma-separated list of sources to skip"
    )

    parser.addoption("--use-changed-rows", action="store_true", help="Run tests only on changed rows")
    parser.addoption("--outages", action="store_true", help="Run tests only on datasets in outages table")
    parser.addoption("--onetime", action="store_true", help="Run tests only meant to be run once or rarely")



def pytest_configure(config):
    config.addinivalue_line("markers", "slow: mark test as slow to run")
    config.addinivalue_line("markers", "veryslow: mark test as very slow to run")
    config.addinivalue_line("markers", "onetime: mark test as only expected to need to be run once")


def pytest_collection_modifyitems(config, items):            
    skip_slow = pytest.mark.skip(reason="need --runslow option to run")
    skip_onetime = pytest.mark.skip(reason="need --onetime option to run")

    tests = []
    slowtests = []
    for item in items:
        if not config.getoption("--runslow") and "veryslow" in item.keywords:
            item.add_marker(skip_slow)
        elif not config.getoption("--onetime") and "onetime" in item.keywords:
            item.add_marker(skip_onetime)
        elif "slow" in item.keywords or "veryslow" in item.keywords:
            slowtests.append(item)
        else:
            tests.append(item)

    # Run slow tests last
    items[:] = tests + slowtests

def expand(id):
    if not isinstance(id, list) and not isinstance(id, dict):
        # This is either null or a string
        return id

    if not isinstance(id, list):
        id = [id]

    out = []
    for x in id:
        if isinstance(x, list):
            out.append(expand(x))
            continue
        
        files = x['files'] if 'files' in x else [None]
        urls = x['urls'] if 'urls' in x else [None]
        sheets = x['sheets'] if 'sheets' in x else None
        on = x['on'] if 'on' in x else None

        files = [files] if isinstance(files, str) else files
        urls = [urls] if isinstance(urls, str) else urls
        sheets = [sheets] if isinstance(sheets, str) else sheets

        # All arrays should be length 1 or otherwise the same length
        n = max(len(files), len(urls))
        assert len(files) in [1,n] and len(urls) in [1,n]

        # Repeat length 1 arrays to be length n
        files = [files[0] for _ in range(n)] if len(files)==1 else files
        urls = [urls[0] for _ in range(n)] if len(urls)==1 else urls

        for u, f in zip(urls, files):
            d = {}
            if u:
                d['url'] = u.strip()
            if f:
                d['file'] = f.strip()
            if sheets:
                d['sheets'] = sheets
            if on:
                d['on'] = on

            out.append(d)

    return out


# Define fixtures for each command line option

@pytest.fixture(scope='session')
def source(request):
    return request.config.option.source

@pytest.fixture(scope='session')
def start_idx(request):
    return int(request.config.option.start)

@pytest.fixture(scope='session')
def skip(request):
    skip = request.config.option.skip
    if skip:
        skip = skip.split(",")
        skip = [x.strip() for x in skip]
    else:
        skip = []
    return skip


@pytest.fixture(scope='session')
def req_csvfile(request):
    return request.config.option.csvfile


@pytest.fixture(scope='session')
def all_datasets(req_csvfile):
    return get_datasets(req_csvfile)


@pytest.fixture(scope='session')
def use_changed_rows(request):
    return request.config.option.use_changed_rows

@pytest.fixture(scope='session')
def outages(request):
    return request.config.option.outages

@pytest.fixture(scope='session')
def datasets(request, all_datasets, use_changed_rows, outages, req_csvfile):
    ds = get_datasets(req_csvfile, use_changed_rows) if use_changed_rows else all_datasets
    ds = get_outage_datasets(ds) if outages else ds
    ds = ds[ds['DataType']==request.config.option.datatype] if request.config.option.datatype else ds
    return ds

@pytest.fixture(scope='session')
def is_combined(datasets):
    def is_combined_dataset(dataset):
        dataset = expand(dataset)
        if isinstance(dataset, list):
            if isinstance(dataset[0], list):
                return True
            else:
                firstfile = dataset[0]['file'] if 'file' in dataset[0] else None
                for x in dataset:
                    if 'url' in x:
                        return True
                    
                    file = x['file'] if 'file' in x else None
                    if file!=firstfile:  # There is more than 1 file case
                        return True

        return False

    return datasets['dataset_id'].apply(is_combined_dataset)

@pytest.fixture(scope='session')
def is_excel(datasets, is_combined):
    return (datasets['DataType']=='Excel') & (~is_combined)

@pytest.fixture(scope='session')
def is_csv(datasets, is_combined):
    return (datasets['DataType']=='CSV') & (~is_combined)

@pytest.fixture(scope='session')
def is_html(datasets, is_combined):
    return (datasets['DataType']=='HTML')

@pytest.fixture(scope='session')
def is_api(datasets):
    return datasets['DataType'].isin(["ArcGIS", 'Carto', 'CKAN', 'Opendatasoft', 'Socrata'])

@pytest.fixture(scope='session')
def remaining_datasets(datasets):
    return get_remaining_datasets(datasets)

@pytest.fixture(scope='session')
def check_for_dataset(all_datasets, datasets):
    def f(source, table_type, state=None, warn=False):
        # Ensure that dataset exists
        df = all_datasets[(all_datasets['SourceName']==source) & (all_datasets['TableType']==table_type)]
        df = df[df['State']==state] if state else df
        assert len(df)>0, 'No dataset matches request'

        # Check if dataset exists in datasets to process
        df = datasets[(datasets['SourceName']==source) & (datasets['TableType']==table_type)]
        df = df[df['State']==state] if state else df
        
        if len(df):
            return True
        elif warn:
            warnings.warn(f"No data found for {source} {table_type}")
        return False
    
    return f