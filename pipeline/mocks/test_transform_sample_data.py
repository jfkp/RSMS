"""
test_transform_sample_data.py — Exemples de tests unitaires avec les mocks RSMS.

Exécution :
    pytest mocks/test_transform_sample_data.py -v

Les fixtures (spark, raw_stands, silver_operations_enriched, etc.)
sont découvertes automatiquement via conftest.py.
"""

import pytest
from decimal import Decimal


# ===================================================================
#  Tests Bronze → intégrité des données source
# ===================================================================

class TestBronzeIntegrity:
    """Vérifie que les mocks bronze respectent les invariants EDA."""

    def test_raw_stands_row_count(self, raw_stands):
        assert raw_stands.count() == 3

    def test_raw_stands_minwr_mostly_null(self, raw_stands):
        """MinWRDiameterBackupChanging est 94 % NULL en prod → 100 % dans le mock."""
        non_null = raw_stands.filter("MinWRDiameterBackupChanging IS NOT NULL").count()
        assert non_null == 0

    def test_raw_stands_shimruleid_has_one_null(self, raw_stands):
        """ShimRuleId a 1 NULL en prod → 1 dans le mock (row F5)."""
        null_count = raw_stands.filter("ShimRuleId IS NULL").count()
        assert null_count == 1

    def test_raw_mounts_null_id_row(self, raw_mounts):
        """Vérifie la présence de la ligne Id=None (edge case Id=0 fix)."""
        assert raw_mounts.count() == 4
        null_ids = raw_mounts.filter("Id IS NULL").count()
        assert null_ids == 1

    def test_raw_manufacters_validity_dates_all_null(self, raw_manufacters):
        """StartDateOfValidity / EndDateOfValidity sont 100 % NULL."""
        for col in ("StartDateOfValidity", "EndDateOfValidity"):
            non_null = raw_manufacters.filter(f"{col} IS NOT NULL").count()
            assert non_null == 0, f"{col} should be 100% NULL"

    def test_raw_machines_serial_all_null(self, raw_machines):
        """SerialNumber, RollMinDiamCapability, RollMinLengthCapability → 100 % NULL."""
        for col in ("SerialNumber", "RollMinDiamCapability", "RollMinLengthCapability"):
            non_null = raw_machines.filter(f"{col} IS NOT NULL").count()
            assert non_null == 0, f"{col} should be 100% NULL"

    def test_raw_sapitems_serial_all_null(self, raw_sapitems):
        """SAPSerialNumber → 100 % NULL."""
        non_null = raw_sapitems.filter("SAPSerialNumber IS NOT NULL").count()
        assert non_null == 0


# ===================================================================
#  Tests Silver → cohérence des FK après nettoyage
# ===================================================================

class TestSilverFKConsistency:
    """Vérifie que les FK silver pointent vers des PK valides."""

    def test_silver_mounts_no_null_id(self, silver_mounts):
        """La ligne Id=None de bronze doit être filtrée en silver."""
        assert silver_mounts.count() == 3
        null_ids = silver_mounts.filter("Id IS NULL").count()
        assert null_ids == 0

    def test_operations_cage_in_stands(self, silver_profiles_operations, silver_stands):
        """Chaque Cage_Associee des opérations existe dans silver_stands."""
        cages_ops = {r.Cage_Associee for r in silver_profiles_operations.select("Cage_Associee").collect()}
        cages_ref = {r.Stand_Name for r in silver_stands.select("Stand_Name").collect()}
        assert cages_ops.issubset(cages_ref), f"Orphan cages: {cages_ops - cages_ref}"

    def test_operations_rectifieuse_in_machines(self, silver_profiles_operations, silver_machines):
        """Chaque Rectifieuse des opérations existe dans silver_machines."""
        recs_ops = {r.Rectifieuse for r in silver_profiles_operations.select("Rectifieuse").collect()}
        recs_ref = {r.Machine_Name for r in silver_machines.select("Machine_Name").collect()}
        assert recs_ops.issubset(recs_ref), f"Orphan machines: {recs_ops - recs_ref}"

    def test_operations_fabricant_in_manufacturers(self, silver_profiles_operations, silver_manufacturers):
        """Chaque Fabricant des opérations existe dans silver_manufacturers."""
        fabs_ops = {r.Fabricant for r in silver_profiles_operations.select("Fabricant").collect()}
        fabs_ref = {r.Manufacturer_Global_Name for r in silver_manufacturers.select("Manufacturer_Global_Name").collect()}
        assert fabs_ops.issubset(fabs_ref), f"Orphan manufacturers: {fabs_ops - fabs_ref}"

    def test_operations_montage_in_mounts(self, silver_profiles_operations, silver_mounts):
        """Chaque Numero_Montage des opérations existe dans silver_mounts."""
        mnt_ops = {r.Numero_Montage for r in silver_profiles_operations.select("Numero_Montage").collect()}
        mnt_ref = {r.Id for r in silver_mounts.select("Id").collect()}
        assert mnt_ops.issubset(mnt_ref), f"Orphan mounts: {mnt_ops - mnt_ref}"

    def test_operations_cylindre_in_cylinders(self, silver_profiles_operations, silver_cylinders):
        """Chaque Numero_Cylindre des opérations existe dans silver_cylinders."""
        cyl_ops = {r.Numero_Cylindre for r in silver_profiles_operations.select("Numero_Cylindre").collect()}
        cyl_ref = {r.Numero_Cylindre for r in silver_cylinders.select("Numero_Cylindre").collect()}
        assert cyl_ops.issubset(cyl_ref), f"Orphan cylinders: {cyl_ops - cyl_ref}"


# ===================================================================
#  Tests Gold → logique métier (tolérance, calculs)
# ===================================================================

class TestGoldBusinessLogic:
    """Vérifie la logique métier simulée dans silver_operations_enriched."""

    def test_tolerance_violation_detected(self, silver_operations_enriched):
        """Row CYL1014 (diam 350 < min 360) doit être hors tolérance."""
        violations = silver_operations_enriched.filter(
            "Diameter_Within_Stand_Tolerance = false"
        )
        assert violations.count() == 1
        row = violations.first()
        assert row.Numero_Cylindre == "F CYL1014"
        assert row.Diametre_Centre_Apres_Operation == 350.0

    def test_in_tolerance_rows(self, silver_operations_enriched):
        """Rows CYL1013 et CYL1015 sont dans la tolérance."""
        in_tol = silver_operations_enriched.filter(
            "Diameter_Within_Stand_Tolerance = true"
        )
        assert in_tol.count() == 2

    def test_wear_per_ton_null_when_no_production(self, silver_operations_enriched):
        """Wear_Per_Ton doit être NULL quand TonCoilProduced est NULL."""
        row = silver_operations_enriched.filter(
            "Numero_Cylindre = 'F CYL1014'"
        ).first()
        assert row.Wear_Per_Ton is None

    def test_remaining_life_null_when_no_duration(self, silver_operations_enriched):
        """Remaining_Life_Pct doit être NULL quand LifeDuration est NULL."""
        row = silver_operations_enriched.filter(
            "Numero_Cylindre = 'F CYL1015'"
        ).first()
        assert row.Remaining_Life_Pct is None

    def test_remaining_life_calculated(self, silver_operations_enriched):
        """Remaining_Life_Pct correct pour CYL1013: (1 - 0.3/5000) * 100."""
        row = silver_operations_enriched.filter(
            "Numero_Cylindre = 'F CYL1013'"
        ).first()
        expected = (1.0 - 0.3 / 5000.0) * 100.0
        assert abs(row.Remaining_Life_Pct - expected) < 0.001


# ===================================================================
#  Tests Audit → intégrité du framework de validation
# ===================================================================

class TestAuditMatchRates:
    """Vérifie la structure et cohérence de audit_match_rates."""

    def test_two_runs_present(self, audit_match_rates):
        """2 runs distincts : run-001 (completed) et run-002 (in-progress)."""
        runs = {r.run_id for r in audit_match_rates.select("run_id").distinct().collect()}
        assert runs == {"run-001", "run-002"}

    def test_completed_run_has_run_end(self, audit_match_rates):
        """run-001 doit avoir run_end renseigné."""
        completed = audit_match_rates.filter("run_id = 'run-001' AND run_end IS NOT NULL")
        assert completed.count() == 3  # 3 relations

    def test_in_progress_run_has_no_run_end(self, audit_match_rates):
        """run-002 doit avoir run_end = NULL."""
        in_prog = audit_match_rates.filter("run_id = 'run-002' AND run_end IS NULL")
        assert in_prog.count() == 3

    def test_match_pct_range(self, audit_match_rates):
        """Tous les match_pct doivent être entre 0 et 100."""
        out = audit_match_rates.filter("match_pct < 0 OR match_pct > 100")
        assert out.count() == 0

    def test_unmatched_detected(self, audit_match_rates):
        """run-002 a 1 unmatched sur la relation ops ↔ manufacturers."""
        row = audit_match_rates.filter(
            "run_id = 'run-002' AND relation = 'ops \u2194 manufacturers'"
        ).first()
        assert row.unmatched == 1
        assert float(row.match_pct) == 99.8


class TestAuditCardinality:
    """Vérifie la structure et cohérence de audit_cardinality."""

    def test_warn_on_duplicate(self, audit_cardinality):
        """run-002 / silver_mounts doit avoir status=WARN (1 doublon)."""
        row = audit_cardinality.filter(
            "run_id = 'run-002' AND table_name = 'silver_mounts'"
        ).first()
        assert row.status == "WARN"
        assert row.total_rows == 17950
        assert row.distinct_keys == 17949

    def test_ok_when_unique(self, audit_cardinality):
        """Toutes les lignes run-001 doivent avoir status=OK."""
        not_ok = audit_cardinality.filter("run_id = 'run-001' AND status != 'OK'")
        assert not_ok.count() == 0


class TestAuditRelationships:
    """Vérifie la structure de audit_relationships."""

    def test_both_directions(self, audit_relationships):
        """Chaque run a les 2 directions."""
        for run in ("run-001", "run-002"):
            dirs = {r.direction for r in audit_relationships.filter(
                f"run_id = '{run}'"
            ).select("direction").collect()}
            assert dirs == {"rectification \u2192 operations", "operations \u2192 rectification"}

    def test_orphans_in_ops_to_rect(self, audit_relationships):
        """Direction operations \u2192 rectification a des orphelins (ops sans profils)."""
        row = audit_relationships.filter(
            "run_id = 'run-001' AND direction = 'operations \u2192 rectification'"
        ).first()
        assert row.orphans == 4
        assert float(row.match_pct) == 99.4


class TestAuditEnrichment:
    """Vérifie la structure de audit_enrichment."""

    def test_row_count(self, audit_enrichment):
        """2 rows (1 par run)."""
        assert audit_enrichment.count() == 2

    def test_perfect_joins_zero_null(self, audit_enrichment):
        """Mount/stand/machine joins doivent être 0 % NULL pour run-001."""
        row = audit_enrichment.filter("run_id = 'run-001'").first()
        assert row.null_mount_join == 0
        assert row.null_stand_join == 0
        assert row.null_machine_join == 0

    def test_cylinder_join_has_orphans(self, audit_enrichment):
        """Cylinder join a des NULLs (cylindres non trouvés)."""
        row = audit_enrichment.filter("run_id = 'run-001'").first()
        assert row.null_cylinder_join == 12
        assert float(row.pct_null_cylinder) == 1.9

    def test_calculated_nulls_present(self, audit_enrichment):
        """Les colonnes calculées ont des NULLs attendus."""
        row = audit_enrichment.filter("run_id = 'run-001'").first()
        assert row.null_wear_per_ton == 195
        assert row.null_remaining_life == 304
        assert row.null_tolerance_flag == 12
