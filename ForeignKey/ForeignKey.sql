WITH
  dd05q AS (
    SELECT dd08l.tabname, 
           dd08l.fieldname,
           dd05s.primpos,
           dd05s.fortable,
           dd05s.forkey,
           dd03l.tabname AS checktable,
           dd03l.fieldname AS checkfield
    FROM CORTEX_S4_CDC.dd08l AS dd08l INNER JOIN CORTEX_S4_CDC.dd05s AS dd05s
                                                                           ON dd08l.tabname	=	dd05s.tabname
                                                                          AND dd08l.fieldname	=	dd05s.fieldname
                                                                   INNER JOIN CORTEX_S4_CDC.dd03l AS dd03l       
                                                                           ON dd08l.checktable	=	dd03l.tabname
                                                                          AND dd05s.primpos	=	dd03l.position),

  table_column AS (
    SELECT table_name, column_name
    FROM CORTEX_S4_CDC.INFORMATION_SCHEMA.COLUMNS
  ),

  table_constraint AS (
    SELECT table_name, 
           REPLACE(constraint_name, CONCAT(table_name,'.'),'') AS constraint_name 
    FROM CORTEX_S4_CDC.INFORMATION_SCHEMA.TABLE_CONSTRAINTS
    WHERE constraint_type = 'FOREIGN KEY'),

  client AS (
    SELECT DISTINCT fieldname
    FROM CORTEX_S4_CDC.dd02l AS dd02l INNER JOIN CORTEX_S4_CDC.dd03l AS dd03l
                                                                           ON dd02l.tabname = dd03l.tabname
                                                                          AND dd02l.as4local = dd03l.as4local
                                                                          AND COALESCE(dd02l.as4vers, '0000') =  COALESCE(dd03l.as4vers, '0000')
    WHERE TABCLASS = 'TRANSP'  
      AND LOWER(dd02l.tabname) IN (SELECT table_name FROM CORTEX_S4_CDC.INFORMATION_SCHEMA.TABLES)
      AND position = '0001'
      AND fieldname  '.INCLUDE'
      AND clidep = 'X'),

  foreign_key_0 AS (
    SELECT  EXCEPT(fortable_count, fortable_first_value, checktable_count, checktable_first_value)
    FROM (SELECT tabname.table_catalog, tabname.table_schema, tabname.table_name, dd05q., 
                 COUNT(DISTINCT dd05q.fortable) OVER (PARTITION BY dd05q.tabname, dd05q.fieldname) AS fortable_count, 
                 FIRST_VALUE(dd05q.fortable) OVER (PARTITION BY  dd05q.tabname, dd05q.fieldname ORDER BY dd05q.fortable ASC) AS fortable_first_value,
                 COUNT(DISTINCT dd05q.checktable) OVER (PARTITION BY dd05q.tabname, dd05q.fieldname) AS checktable_count, 
                 FIRST_VALUE(dd05q.checktable) OVER (PARTITION BY  dd05q.tabname, dd05q.fieldname ORDER BY dd05q.fortable ASC) AS checktable_first_value  
          FROM dd05q INNER JOIN CORTEX_S4_CDC.INFORMATION_SCHEMA.TABLES AS tabname
                             ON dd05q.tabname = UPPER(tabname.table_name)
                     INNER JOIN CORTEX_S4_CDC.INFORMATION_SCHEMA.TABLES AS checktable
                             ON dd05q.checktable = UPPER(checktable.table_name)
          WHERE fieldname NOT IN (SELECT  FROM client)
            AND checkfield NOT IN (SELECT  FROM client))
    WHERE fortable_count = 1
      AND fortable = fortable_first_value
      AND checktable_count = 1
      AND checktable_first_value = checktable_first_value 
      AND fortable  checktable
      AND tabname = fortable),

  foreign_key_1 AS (      
    SELECT foreign_key_0.table_catalog,
           foreign_key_0.table_schema,
           foreign_key_0.table_name,
           foreign_key_0.tabname, 
           foreign_key_0.fieldname, 
           foreign_key_0.fortable, 
           foreign_key_0.checktable, 
           STRING_AGG(foreign_key_0.forkey, ', ' ORDER BY primpos ASC) AS forkey, 
           STRING_AGG(foreign_key_0.checkfield, ', ' ORDER BY primpos ASC) AS checkfield
    FROM foreign_key_0 INNER JOIN table_column
                               ON LOWER(foreign_key_0.tabname) = table_column.table_name
                              AND LOWER(REGEXP_REPLACE(REGEXP_REPLACE(foreign_key_0.fieldname, '^', ''), '', '_')) = table_column.column_name                            
    GROUP BY foreign_key_0.table_catalog, foreign_key_0.table_schema, foreign_key_0.table_name, foreign_key_0.tabname, foreign_key_0.fieldname, foreign_key_0.fortable, foreign_key_0.checktable),    

  foreign_key_2 AS (
    SELECT foreign_key_1.,
           CASE WHEN table_constraint.constraint_name IS NULL
                THEN CONCAT('ADD CONSTRAINT IF NOT EXISTS ', LOWER(REGEXP_REPLACE(REGEXP_REPLACE(fieldname, '^', ''), '', '_')), ' ', 
                            'FOREIGN KEY (', LOWER(REGEXP_REPLACE(REGEXP_REPLACE(forkey, '^', ''), '', '_')),') ',
                            'REFERENCES `', table_catalog, '.CORTEX_S4_CDC.', LOWER(checktable), '`(', LOWER(REGEXP_REPLACE(REGEXP_REPLACE(checkfield, '^', ''), '', '_')),') NOT ENFORCED')
                ELSE NULL
           END AS ddl_add_constraint,
           CASE WHEN table_constraint.constraint_name IS NOT NULL
                THEN CONCAT('DROP CONSTRAINT IF EXISTS ', LOWER(REGEXP_REPLACE(REGEXP_REPLACE(fieldname, '^', ''), '', '_'))) 
                ELSE NULL
           END AS ddl_drop_constraint,
           CASE WHEN table_constraint.constraint_name IS NULL
                THEN LOWER(REGEXP_REPLACE(REGEXP_REPLACE(forkey, '^', ''), '', '_')) 
                ELSE NULL
           END AS add_constraint,
           CASE WHEN table_constraint.constraint_name IS NOT NULL
                THEN LOWER(REGEXP_REPLACE(REGEXP_REPLACE(forkey, '^', ''), '', '_')) 
                ELSE NULL
           END AS drop_constraint                     
   FROM foreign_key_1 LEFT OUTER JOIN table_constraint
                                   ON LOWER(foreign_key_1.tabname) = table_constraint.table_name
                                  AND LOWER(REGEXP_REPLACE(REGEXP_REPLACE(foreign_key_1.fieldname, '^', ''), '', '_')) = table_constraint.constraint_name),   

  foreign_key_3 AS ( 
    SELECT table_catalog AS Project,
           table_schema AS Dataset,
           table_name AS Table, 
           tabname,
           STRING_AGG(add_constraint, ', ' ORDER BY fieldname ASC) AS AddConstraint,
           STRING_AGG(drop_constraint, ', ' ORDER BY fieldname ASC) AS DropConstraint,            
           CASE WHEN STRING_AGG(ddl_add_constraint) IS NOT NULL
                THEN CONCAT('ALTER TABLE `', table_catalog, '.CORTEX_S4_CDC.', LOWER(tabname),'`rn',STRING_AGG(ddl_add_constraint, ', rn' ORDER BY fieldname ASC), ';') 
                ELSE NULL 
           END AS AddConstraintDDL,
           CASE WHEN STRING_AGG(ddl_drop_constraint) IS NOT NULL
                THEN CONCAT('ALTER TABLE `', table_catalog, '.CORTEX_S4_CDC.', LOWER(tabname),'`rn',STRING_AGG(ddl_drop_constraint, ', rn' ORDER BY fieldname ASC), ';')
                ELSE NULL
           END AS DropConstraintDDL 
    FROM foreign_key_2
    GROUP BY table_catalog, table_schema, table_name, tabname
    ORDER BY table_catalog, table_schema, table_name, tabname)

SELECT  EXCEPT(tabname) 
FROM foreign_key_3

