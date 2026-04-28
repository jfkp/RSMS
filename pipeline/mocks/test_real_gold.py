"""test_real_gold.py — Quality checks on real gold views.

Run: pytest mocks/test_real_gold.py -v
"""
import pytest


# ===================================================================
#  View existence & non-empty
# ===================================================================

class TestGoldViewsExist:
    """Chaque vue gold doit exister et contenir des données."""

    def test_vw_cylinder_all_not_empty(self, real_vw_cylinder_all):
        assert real_vw_cylinder_all.count() > 0

    def test_vw_wear_by_stand_not_empty(self, real_vw_wear_by_stand):
        assert real_vw_wear_by_stand.count() > 0

    def test_vw_wear_by_manufacturer_not_empty(self, real_vw_wear_by_manufacturer):
        assert real_vw_wear_by_manufacturer.count() > 0

    def test_vw_cylinder_lifecycle_not_empty(self, real_vw_cylinder_lifecycle):
        assert real_vw_cylinder_lifecycle.count() > 0

    def test_vw_mount_production_not_empty(self, real_vw_mount_production):
        assert real_vw_mount_production.count() > 0

    def test_vw_machine_performance_not_empty(self, real_vw_machine_performance):
        assert real_vw_machine_performance.count() > 0


# ===================================================================
#  Tolerance violations logic
# ===================================================================

class TestGoldToleranceViolations:
    """Vérifie la logique métier des violations de tolérance."""

    def test_all_rows_are_violations(self, real_vw_tolerance_violations):
        """La vue ne doit contenir que des opérations hors tolérance."""
        total = real_vw_tolerance_violations.count()
        if total == 0:
            pytest.skip("No tolerance violations found")
        # ecart_vs_min < 0 OR ecart_vs_max < 0 means out of tolerance
        cols = set(real_vw_tolerance_violations.columns)
        if "ecart_vs_min" in cols and "ecart_vs_max" in cols:
            in_tolerance = real_vw_tolerance_violations.filter(
                "ecart_vs_min >= 0 AND ecart_vs_max >= 0"
            ).count()
            assert in_tolerance == 0, f"{in_tolerance} rows are actually in tolerance"

    def test_required_columns(self, real_vw_tolerance_violations):
        cols = set(real_vw_tolerance_violations.columns)
        for c in ["Numero_Cylindre", "Cage_Associee", "Diametre_Centre_Apres_Operation",
                  "tolerance_min", "tolerance_max"]:
            assert c in cols, f"Missing column {c}"


# ===================================================================
#  Aggregation sanity
# ===================================================================

class TestGoldAggregationSanity:
    """Vérifie la cohérence des agrégations gold."""

    def test_wear_by_stand_unique_cages(self, real_vw_wear_by_stand):
        """Chaque cage ne doit apparaître qu'une fois."""
        total = real_vw_wear_by_stand.count()
        distinct = real_vw_wear_by_stand.select("Cage_Associee").distinct().count()
        assert total == distinct, f"{total} rows but {distinct} distinct cages"

    def test_wear_by_manufacturer_unique(self, real_vw_wear_by_manufacturer):
        total = real_vw_wear_by_manufacturer.count()
        distinct = real_vw_wear_by_manufacturer.select("Fabricant").distinct().count()
        assert total == distinct, f"{total} rows but {distinct} distinct manufacturers"

    def test_cylinder_lifecycle_unique(self, real_vw_cylinder_lifecycle):
        total = real_vw_cylinder_lifecycle.count()
        distinct = real_vw_cylinder_lifecycle.select("Numero_Cylindre").distinct().count()
        assert total == distinct, f"{total} rows but {distinct} distinct cylinders"

    def test_mount_production_unique(self, real_vw_mount_production):
        total = real_vw_mount_production.count()
        distinct = real_vw_mount_production.select("Numero_Montage").distinct().count()
        assert total == distinct, f"{total} rows but {distinct} distinct mounts"

    def test_machine_performance_unique(self, real_vw_machine_performance):
        total = real_vw_machine_performance.count()
        distinct = real_vw_machine_performance.select("Rectifieuse").distinct().count()
        assert total == distinct, f"{total} rows but {distinct} distinct machines"

    def test_positive_nb_operations(self, real_vw_wear_by_stand):
        """nb_operations doit être > 0 pour chaque cage."""
        invalid = real_vw_wear_by_stand.filter("nb_operations <= 0").count()
        assert invalid == 0, f"{invalid} cages with nb_operations <= 0"

    def test_avg_usure_non_negative(self, real_vw_wear_by_stand):
        """avg_usure_totale ne doit pas être négative."""
        invalid = real_vw_wear_by_stand.filter("avg_usure_totale < 0").count()
        assert invalid == 0, f"{invalid} cages with negative avg wear"

    def test_lifecycle_usure_cumulee_positive(self, real_vw_cylinder_lifecycle):
        """usure_cumulee doit être >= 0 pour chaque cylindre."""
        invalid = real_vw_cylinder_lifecycle.filter(
            "usure_cumulee IS NOT NULL AND usure_cumulee < 0"
        ).count()
        assert invalid == 0, f"{invalid} cylinders with negative cumulative wear"

    def test_remaining_life_pct_range(self, real_vw_cylinder_lifecycle):
        """remaining_life_pct doit être entre 0 et 200 (marge pour anomalies)."""
        invalid = real_vw_cylinder_lifecycle.filter(
            "remaining_life_pct IS NOT NULL AND (remaining_life_pct < 0 OR remaining_life_pct > 200)"
        ).count()
        assert invalid == 0, f"{invalid} cylinders with remaining_life_pct out of [0, 200]"
