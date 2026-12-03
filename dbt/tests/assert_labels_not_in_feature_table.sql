-- Forward-looking columns must never be in the feature table.

select column_name
from information_schema.columns
where
    table_name = 'research_features_daily'
    and (column_name like 'fwd%' or column_name like '%forward%' or column_name like '%label%')
