-- The tables are files in a folder on this computer.
CREATE CATALOG lake WITH (
    'type' = 'iceberg',
    'catalog-type' = 'hadoop',
    'warehouse' = 'file:///warehouse'
);
