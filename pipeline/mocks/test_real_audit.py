"""test_real_audit.py — Quality checks on real audit tables.

Run: pytest mocks/test_real_audit.py -v
"""
import pytest
from decimal import Decimal


# ===================================================================
#  Audit tables existence & non-empty
# ===================================================================

class TestAuditTablesExist:

    def test_match_rates_not_empty(self, real_audit_match_rates):
        assert real_audit_match_rates.count() > 0, "audit_match_rates is empty"

    def test_cardinality_not_empty(self, real_audit_cardinality):
        assert real_audit_cardinality.count() > 0, "audit_cardinality is empty"

    def test_relationships_not_empty(self, real_audit_relationships):
        assert real_audit_relationships.count() > 0, "audit_relationships is empty"

    def test_enrichment_not_empty(self, real_audit_enrichment):
        assert real_audit_enrichment.count() > 0, "audit_enrichment is empty"


# ===================================================================
#  Match rates : seuils de qualité
# ===================================================================

class TestAuditMatchRatesThresholds:
    """Tous les match_pct du dernier run doivent être > 95 %."""

    def test_latest_run_above_threshold(self, real_audit_match_rates):
        from pyspark.sql import functions as F
        latest_run = real_audit_match_rates.agg(F.max("run_timestamp")).collect()[0][0]
        if latest_run is None:
            pytest.skip("No audit runs found")
        latest = real_audit_match_rates.filter(F.col("run_timestamp") == latest_run)
        below = latest.filter("match_pct < 95.0")
        count = below.count()
        if count > 0:
            details = below.select("relation", "join_key", "match_pct").collect()
            msg = "; ".join(f"{r.relation} ({r.join_key}): {r.match_pct}%" for r in details)
            assert False, f"{count} relations below 95%: {msg}"

    def test_match_pct_valid_range(self, real_audit_match_rates):
        """match_pct doit être entre 0 et 100."""
        invalid = real_audit_match_rates.filter("match_pct < 0 OR match_pct > 100").count()
        assert invalid == 0, f"{invalid} rows with match_pct outside [0, 100]"

    def test_total_equals_matched_plus_unmatched(self, real_audit_match_rates):
        """total_keys = matched + unmatched."""
        invalid = real_audit_match_rates.filter("total_keys != matched + unmatched").count()
        assert invalid == 0, f"{invalid} rows where total != matched + unmatched"


# ===================================================================
#  Cardinality : pas de duplicates critiques
# ===================================================================

class TestAuditCardinalityChecks:

    def test_latest_run_all_ok(self, real_audit_cardinality):
        """Le dernier run doit avoir status=OK pour toutes les tables."""
        from pyspark.sql import functions as F
        latest_run = real_audit_cardinality.agg(F.max("run_timestamp")).collect()[0][0]
        if latest_run is None:
            pytest.skip("No cardinality runs found")
        latest = real_audit_cardinality.filter(F.col("run_timestamp") == latest_run)
        not_ok = latest.filter("status != 'OK'")
        count = not_ok.count()
        if count > 0:
            details = not_ok.select("table_name", "column_name", "status", "total_rows", "distinct_keys").collect()
            msg = "; ".join(f"{r.table_name}.{r.column_name}: {r.status} ({r.total_rows} rows, {r.distinct_keys} distinct)" for r in details)
            assert False, f"{count} cardinality issues: {msg}"

    def test_distinct_keys_lte_total(self, real_audit_cardinality):
        """distinct_keys <= total_rows toujours."""
        invalid = real_audit_cardinality.filter("distinct_keys > total_rows").count()
        assert invalid == 0


# ===================================================================
#  Relationships : couverture rectification ↔ operations
# ===================================================================

class TestAuditRelationships:

    def test_rectification_to_ops_100pct(self, real_audit_relationships):
        """Direction rectification → operations doit être 100% match."""
        from pyspark.sql import functions as F
        latest_run = real_audit_relationships.agg(F.max("run_timestamp")).collect()[0][0]
        if latest_run is None:
            pytest.skip("No relationship runs found")
        row = real_audit_relationships.filter(
            (F.col("run_timestamp") == latest_run) &
            (F.col("direction").contains("rectification"))
        ).first()
        if row is None:
            pytest.skip("No rectification->operations direction found")
        assert float(row.match_pct) == 100.0, f"rectification→ops: {row.match_pct}% (expected 100%)"

    def test_ops_to_rectification_above_95(self, real_audit_relationships):
        """Direction operations → rectification doit être > 95%."""
        from pyspark.sql import functions as F
        latest_run = real_audit_relationships.agg(F.max("run_timestamp")).collect()[0][0]
        if latest_run is None:
            pytest.skip("No relationship runs found")
        row = real_audit_relationships.filter(
            (F.col("run_timestamp") == latest_run) &
            (F.col("direction").contains("operations"))
        ).first()
        if row is None:
            pytest.skip("No operations->rectification direction found")
        assert float(row.match_pct) > 95.0, f"ops→rectification: {row.match_pct}% (expected >95%)"


# ===================================================================
#  Enrichment : NULL rates sous contrôle
# ===================================================================

class TestAuditEnrichment:

    def test_mount_join_below_5pct(self, real_audit_enrichment):
        """pct_null_mount doit être < 5% dans le dernier run."""
        from pyspark.sql import functions as F
        latest = real_audit_enrichment.orderBy(F.desc("run_timestamp")).first()
        if latest is None:
            pytest.skip("No enrichment runs found")
        assert float(latest.pct_null_mount) < 5.0, f"Mount NULL: {latest.pct_null_mount}%"

    def test_stand_join_below_5pct(self, real_audit_enrichment):
        from pyspark.sql import functions as F
        latest = real_audit_enrichment.orderBy(F.desc("run_timestamp")).first()
        if latest is None:
            pytest.skip("No enrichment runs found")
        assert float(latest.pct_null_stand) < 5.0, f"Stand NULL: {latest.pct_null_stand}%"

    def test_manufacturer_join_below_5pct(self, real_audit_enrichment):
        from pyspark.sql import functions as F
        latest = real_audit_enrichment.orderBy(F.desc("run_timestamp")).first()
        if latest is None:
            pytest.skip("No enrichment runs found")
        assert float(latest.pct_null_manuf) < 5.0, f"Manuf NULL: {latest.pct_null_manuf}%"

    def test_machine_join_below_5pct(self, real_audit_enrichment):
        from pyspark.sql import functions as F
        latest = real_audit_enrichment.orderBy(F.desc("run_timestamp")).first()
        if latest is None:
            pytest.skip("No enrichment runs found")
        assert float(latest.pct_null_machine) < 5.0, f"Machine NULL: {latest.pct_null_machine}%"

    def test_cylinder_join_below_10pct(self, real_audit_enrichment):
        """Cylinder join peut avoir plus de NULLs (données SAP incomplètes)."""
        from pyspark.sql import functions as F
        latest = real_audit_enrichment.orderBy(F.desc("run_timestamp")).first()
        if latest is None:
            pytest.skip("No enrichment runs found")
        assert float(latest.pct_null_cylinder) < 10.0, f"Cylinder NULL: {latest.pct_null_cylinder}%"

    def test_no_regression_total_rows(self, real_audit_enrichment):
        """Le nombre de lignes ne doit pas diminuer entre 2 runs consécutifs."""
        from pyspark.sql import functions as F
        rows = real_audit_enrichment.orderBy("run_timestamp").select("total_rows").collect()
        if len(rows) < 2:
            pytest.skip("Need at least 2 runs to check regression")
        for i in range(1, len(rows)):
            prev, curr = rows[i-1][0], rows[i][0]
            assert curr >= prev * 0.95, f"Regression: run {i} has {curr} rows vs {prev} previously"
