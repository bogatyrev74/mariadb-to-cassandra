import os
import re
import sys
import gzip
import argparse
import sqlparse
from sqlparse.sql import IdentifierList, Identifier, Comparison, Where
from collections import Counter, defaultdict
from itertools import combinations

class LogParser:
    """Die Klasse ist ausschließlich für das Öffnen, Lesen und Streamen von Zeichenketten aus Dateien (einschließlich .gz-Dateien) zuständig."""
    def __init__(self, file_path):
        self.file_path = file_path

    def stream_lines(self):
        """Öffnet eine Datei (normal oder gzip) und gibt die Zeilen nacheinander zurück."""
        if not os.path.exists(self.file_path):
            print(f"[-] Fehler: Datei {self.file_path} nicht gefunden.", file=sys.stderr)
            return

        # Überprüfung der Dateierweiterung auf gzip-Unterstützung
        is_gzip = self.file_path.endswith('.gz')
        open_func = gzip.open if is_gzip else open
        mode = 'rt' if is_gzip else 'r' # rt - Text für gzip lesen

        print(f"[+] Öffnen einer Datei: {self.file_path}")

        try:
            with open_func(self.file_path, mode, encoding='utf-8', errors='ignore') as f:
                for line in f:
                    yield line
        except Exception as e:
            print(f"[-] Fehler beim Lesen der Datei: {e}", file=sys.stderr)


class SchemaAnalyzer:
    """Die Klasse ist für das Parsen von SQL-Abfragen und das Sammeln von Statistiken zuständig."""
    def __init__(self):
        # (TableA, TableB) -> count
        self.join_frequency = Counter()
        # Table -> {Column: count}
        self.where_columns = defaultdict(Counter)

    # Zeilen des General Log: "<Zeit>\t <Thread-ID> Query\t<SQL>", die Zeit fehlt bei MariaDB oft
    LOG_LINE = re.compile(r"^(?:\S+(?:\s+\S+)?)?\s*\d+\s(Query|Execute)\t(.*)$")

    def analyze_line(self, line):
        """Bereinigt die Logzeile und wertet SELECT-Anweisungen aus."""
        match = self.LOG_LINE.match(line.rstrip("\n"))
        clean_line = (match.group(2) if match else line).strip()
        # MySQL-Logkommentare und leere Zeilen werden übersprungen
        if not clean_line or clean_line.startswith(('#', '--', '/*')):
            return False

        found = False
        for stmt in sqlparse.parse(clean_line):
            if stmt.get_type() != 'SELECT':
                continue
            found = True
            aliases = self._extract_tables(stmt)
            tables = sorted(set(aliases.values()))
            # 1. Jedes Tabellenpaar eines JOINs zählen
            for pair in combinations(tables, 2):
                self.join_frequency[pair] += 1
            # 2. WHERE-Bedingungen zählen
            self._extract_where_conditions(stmt, aliases, tables)
        return found

    def _clean_name(self, name):
        if not name:
            return ""
        return name.replace('`', '').replace('"', '').replace("'", "").strip().lower()

    def _extract_tables(self, stmt):
        """Liefert {Alias oder Name: Tabelle} für alles nach FROM und JOIN."""
        aliases = {}
        expect_table = False
        for token in stmt.tokens:
            if token.is_whitespace:
                continue
            if token.is_keyword:
                word = token.normalized.upper()
                expect_table = word == 'FROM' or word.endswith('JOIN')
                continue
            if expect_table:
                items = token.get_identifiers() if isinstance(token, IdentifierList) else [token]
                for item in items:
                    if isinstance(item, Identifier) and item.get_real_name():
                        table = self._clean_name(item.get_real_name())
                        aliases[self._clean_name(item.get_alias()) or table] = table
                        aliases[table] = table
            expect_table = False
        return aliases

    def _comparisons(self, group):
        for token in group.tokens:
            if isinstance(token, Comparison):
                yield token
            elif token.is_group:
                yield from self._comparisons(token)

    def _extract_where_conditions(self, stmt, aliases, tables):
        for where in (t for t in stmt.tokens if isinstance(t, Where)):
            for comparison in self._comparisons(where):
                left = comparison.left
                if not isinstance(left, Identifier):
                    continue
                column = self._clean_name(left.get_real_name())
                parent = self._clean_name(left.get_parent_name())
                if parent:
                    table = aliases.get(parent, parent)
                else:
                    table = tables[0] if len(tables) == 1 else "global"
                if column:
                    self.where_columns[table][column] += 1


class CassandraSchemaGenerator:
    """Die Klasse ist ausschließlich dafür zuständig, die gesammelten Statistiken in das Cassandra CQL-Schema zu übersetzen."""
    def __init__(self, analyzer: SchemaAnalyzer, min_join_threshold=5):
        self.analyzer = analyzer
        self.min_join_threshold = min_join_threshold

    def generate_cql(self, keyspace_name="generated_keyspace"):
        cql_statements = []
        cql_statements.append(
            f"CREATE KEYSPACE IF NOT EXISTS {keyspace_name} \n"
            f"WITH replication = {{'class': 'SimpleStrategy', 'replication_factor': 1}};"
        )
        cql_statements.append(f"USE {keyspace_name};\n")

        denormalized_tables = set()

        # 1. Denormalisierung häufiger Joins
        for pair, count in self.analyzer.join_frequency.items():
            if count >= self.min_join_threshold:
                table_a, table_b = pair
                denormalized_name = f"{table_a}_by_{table_b}"
                denormalized_tables.add(table_a)
                denormalized_tables.add(table_b)

                clustering_cols = list(self.analyzer.where_columns[table_a].keys()) + list(self.analyzer.where_columns[table_b].keys())
                clustering_cols = list(dict.fromkeys(clustering_cols))

                cql = self._build_table_cql(denormalized_name, clustering_cols, is_denormalized=True, base_tables=pair)
                cql_statements.append(cql)

        # 2. Isolierte Tabellen (wenige oder keine JOINs)
        all_tables = set(self.analyzer.where_columns.keys()) - {'global', 'unknown'}
        standalone_tables = all_tables - denormalized_tables

        for table in standalone_tables:
            clustering_cols = list(self.analyzer.where_columns[table].keys())
            cql = self._build_table_cql(table, clustering_cols)
            cql_statements.append(cql)

        return "\n\n".join(cql_statements)

    def _build_table_cql(self, table_name, clustering_cols, is_denormalized=False, base_tables=None):
        partition_key = f"{base_tables[1]}_id" if is_denormalized else "id"
        clustering_cols = [c for c in clustering_cols if c != partition_key and c != 'id']

        columns = {partition_key: "uuid"}

        for col in clustering_cols:
            if any(x in col for x in ['date', 'time', 'ts', 'created', 'updated']):
                columns[col] = "timestamp"
            elif 'id' in col:
                columns[col] = "uuid"
            elif any(x in col for x in ['count', 'status', 'num', 'qty', 'is_']):
                columns[col] = "int"
            elif any(x in col for x in ['price', 'amount', 'sum', 'balance']):
                columns[col] = "decimal"
            else:
                columns[col] = "text"

        if is_denormalized:
            columns[f"{base_tables[0]}_payload"] = "text"
            columns[f"{base_tables[1]}_payload"] = "text"
        else:
            columns["data_payload"] = "text"

        col_definitions = [f"    {col} {dtype}" for col, dtype in columns.items()]

        if clustering_cols:
            pk_string = f"PRIMARY KEY (({partition_key}), {', '.join(clustering_cols)})"
        else:
            pk_string = f"PRIMARY KEY ({partition_key})"

        col_definitions.append(f"    {pk_string}")

        cql = f"CREATE TABLE IF NOT EXISTS {table_name} (\n" + ",\n".join(col_definitions) + "\n)"

        if clustering_cols:
            order_by = ", ".join([f"{col} DESC" for col in clustering_cols])
            cql += f" WITH CLUSTERING ORDER BY ({order_by});"
        else:
            cql += ";"

        return cql


def main():
    parser = argparse.ArgumentParser(description="MySQL-Log-Analyzer (einschließlich .gz) zur Generierung der Cassandra-DB-Architektur.")
    parser.add_argument("-i", "--input", required=True, help="Pfad zur Protokolldatei (z. B. query.log oder query.log.1.gz).")
    parser.add_argument("-o", "--output", default="schema.cql", help="Pfad zum Speichern der fertigen CQL-Schemadatei.")
    parser.add_argument("-t", "--threshold", type=int, default=5, help="JOIN-Übereinstimmungsschwelle für die Denormalisierung.")
    parser.add_argument("-k", "--keyspace", default="generated_keyspace", help="Der Name des in Cassandra erstellten Keyspace.")

    args = parser.parse_args()

    # 1. Initialisiere den Parser für eine bestimmte Datei
    log_parser = LogParser(args.input)

    # 2. Initialisierung eines leeren Strukturanalysators
    analyzer = SchemaAnalyzer()

    # Wir beginnen, Datenströme vom Parser zum Analysator zu übertragen
    processed_lines = 0
    success_queries = 0

    for line in log_parser.stream_lines():
        processed_lines += 1
        if analyzer.analyze_line(line):
            success_queries += 1

    print(f"[+] Protokollanalyse abgeschlossen. Gelesene Zeilen: {processed_lines}, Gültige SELECT-Abfragen: {success_queries}")

    if success_queries == 0:
        print("[-] Warnung: Im Protokoll wurden keine geeigneten SELECT-Abfragen zum Erstellen des Schemas gefunden.")
        sys.exit(0)

    # 3. Wir leiten den Analysator an den Schaltungsgenerator weiter.
    generator = CassandraSchemaGenerator(analyzer, min_join_threshold=args.threshold)
    cql_schema = generator.generate_cql(keyspace_name=args.keyspace)

    # Ergebnis speichern
    try:
        with open(args.output, 'w', encoding='utf-8') as f:
            f.write(cql_schema)
        print(f"[+] Cassandra-Schema erfolgreich generiert und gespeichert unter: {args.output}")
    except Exception as e:
        print(f"[-] Fehler beim Schreiben der Ausgabedatei: {e}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
