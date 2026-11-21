import pandas as pd

import openpolicedata as opd

def test_get_years_manual(monkeypatch, datasets):

    df = pd.DataFrame({"year": [2015, 2016, 2018], "month": [2, 3, 4], "day": [4, 5, 6]})
    def mock_load(self):
        a = 1
    monkeypatch.setattr(opd.data_loaders.csv_class.Csv, 'load', mock_load)

    df_run = datasets.drop_duplicates(subset=['State', 'SourceName', 'TableType','Agency'])
    for _, row in df_run.iterrows():
        src = opd.Source(row['SourceName'], state=row['State'], agency=row['Agency'])
        years = src.get_years(row['TableType'], manual=True, force=True)

def test_csv_never_fails_if_else_in_get_years():
    raise NotImplementedError()