# From MariaDB to Cassandra via the query log

**Full article (German): [bogatyrev.de/mariadb-cassandra.html](https://bogatyrev.de/mariadb-cassandra.html)**

Cassandra tables are designed around queries. So this script looks at the queries that are really executed: it
reads the general query log of MySQL or MariaDB, counts JOINs and WHERE columns and writes a draft CQL schema.

```
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
python migrate.py -i example.log -t 1 -o schema.cql
python migrate.py -i query.log.2.gz -k shop
```

`-t` sets how often a JOIN has to occur before its tables are merged (default 5). The file is read line by line,
so logs of several gigabytes are fine.

Recording the log, for 10 to 15 minutes and **on a replica**:

```sql
SET GLOBAL general_log_file = '/var/log/mysql/query.log';
SET GLOBAL general_log = 'ON';
```

The log contains all values in plain text, also personal data. `logrotate.conf` keeps its size under control.

**The result is a draft.** Types are guessed from the column names, and only queries written on one line are
recognized. Check partition keys and replication before you use it.

## License

[MIT](LICENSE) · Alexander Bogatyrev · [bogatyrev.de](https://bogatyrev.de)
