"""test_real_silver.py — Quality checks on real silver tables.

Run: pytest mocks/test_real_silver.py -v
"""
import pytest


# ===================================================================
#  Cardinality : clé primaire unique
# ===================================================================

class TestSilverCardinality:
    """Chaque table silver doit avoir des clés primaires uniques."""

    @pytest.mark.parametrize("fixture_name,pk", [
        ("real_silver_stands", "Id"),
        ("real_silver_mounts", "Id"),
        ("real_silver_manufacturers", "Id"),
        ("real_silver_machines", "Id"),
        ("real_silver_cylinders", "Id"),
    ])
    def test_pk_unique(self, fixture_name, pk, request):
        df = request.getfixturevalue(fixture_name)
        total = df.count()
        distinct = df.select(pk).distinct().count()
        assert total == distinct, f"{fixture_name}.{pk}: {total} rows but {distinct} distinct"

    def test_no_null_pk_stands(self, real_silver_stands):
        assert real_silver_stands.filter("Id IS NULL").count() == 0

    def test_no_null_pk_mounts(self, real_silver_mounts):
        """Id=None rows should have been filtered (fix handle_NULLs)."""
        assert real_silver_mounts.filter("Id IS NULL").count() == 0

    def test_no_null_pk_manufacturers(self, real_silver_manufacturers):
        assert real_silver_manufacturers.filter("Id IS NULL").count() == 0

    def test_no_null_pk_machines(self, real_silver_machines):
        assert real_silver_machines.filter("Id IS NULL").count() == 0

    def test_no_null_pk_cylinders(self, real_silver_cylinders):
        assert real_silver_cylinders.filter("Id IS NULL").count() == 0


# ===================================================================
#  FK consistency : operations → reference tables
# ===================================================================

class TestSilverFKConsistency:
    """Vérifie que les FK des opérations pointent vers des PK valides."""

    def test_cage_in_stands(self, real_silver_profiles_operations, real_silver_stands):
        ops_keys = set(r[0] for r in real_silver_profiles_operations.select("Cage_Associee").distinct().collect())
        ref_keys = set(r[0] for r in real_silver_stands.select("Stand_Name").distinct().collect())
        orphans = ops_keys - ref_keys
        assert len(orphans) == 0, f"Orphan Cage_Associee: {orphans}"

    def test_rectifieuse_in_machines(self, real_silver_profiles_operations, real_silver_machines):
        ops_keys = set(r[0] for r in real_silver_profiles_operations.select("Rectifieuse").distinct().collect())
        ref_keys = set(r[0] for r in real_silver_machines.select("Machine_Name").distinct().collect())
        orphans = ops_keys - ref_keys
        assert len(orphans) == 0, f"Orphan Rectifieuse: {orphans}"

    def test_fabricant_in_manufacturers(self, real_silver_profiles_operations, real_silver_manufacturers):
        ops_keys = set(r[0] for r in real_silver_profiles_operations.select("Fabricant").distinct().collect())
        ref_keys = set(r[0] for r in real_silver_manufacturers.select("Manufacturer_Global_Name").distinct().collect())
        orphans = ops_keys - ref_keys
        assert len(orphans) == 0, f"Orphan Fabricant: {orphans}"

    def test_montage_in_mounts(self, real_silver_profiles_operations, real_silver_mounts):
        ops_keys = set(r[0] for r in real_silver_profiles_operations.select("Numero_Montage").distinct().collect())
        ref_keys = set(r[0] for r in real_silver_mounts.select("Id").distinct().collect())
        orphans = ops_keys - ref_keys
        assert len(orphans) == 0, f"Orphan Numero_Montage: {orphans}"

    def test_cylindre_in_cylinders(self, real_silver_profiles_operations, real_silver_cylinders):
        ops_keys = set(r[0] for r in real_silver_profiles_operations.select("Numero_Cylindre").distinct().collect())
        ref_keys = set(r[0] for r in real_silver_cylinders.select("Numero_Cylindre").distinct().collect())
        orphans = ops_keys - ref_keys
        assert len(orphans) == 0, f"Orphan Numero_Cylindre: {orphans}"


# ===================================================================
#  Enriched table : join quality
# ===================================================================

class TestSilverEnriched:
    """Vérifie la qualité des jointures dans silver_operations_enriched."""

    def test_not_empty(self, real_silver_operations_enriched):
        assert real_silver_operations_enriched.count() > 0

    def test_mount_join_low_null(self, real_silver_operations_enriched):
        """TonCoilProduced should be mostly non-null (mount join works)."""
        total = real_silver_operations_enriched.count()
        null_n = real_silver_operations_enriched.filter("TonCoilProduced IS NULL").count()
        pct = null_n / total * 100 if total > 0 else 0
        assert pct < 50, f"Mount join: {pct:.1f}% NULL TonCoilProduced (expected <50%)"

    def test_stand_join_low_null(self, real_silver_operations_enriched):
        """MinDiameterWorkingRollTop should be mostly non-null."""
        total = real_silver_operations_enriched.count()
        null_n = real_silver_operations_enriched.filter("MinDiameterWorkingRollTop IS NULL").count()
        pct = null_n / total * 100 if total > 0 else 0
        assert pct < 10, f"Stand join: {pct:.1f}% NULL (expected <10%)"

    def test_wear_per_ton_exists(self, real_silver_operations_enriched):
        """Colonne calculée Wear_Per_Ton doit exister."""
        assert "Wear_Per_Ton" in real_silver_operations_enriched.columns

    def test_remaining_life_exists(self, real_silver_operations_enriched):
        assert "Remaining_Life_Pct" in real_silver_operations_enriched.columns

    def test_tolerance_flag_exists(self, real_silver_operations_enriched):
        assert "Diameter_Within_Stand_Tolerance" in real_silver_operations_enriched.columns

    def test_tolerance_flag_values(self, real_silver_operations_enriched):
        """Diameter_Within_Stand_Tolerance doit être true, false ou null."""
        invalid = real_silver_operations_enriched.filter(
            "Diameter_Within_Stand_Tolerance IS NOT NULL "
            "AND Diameter_Within_Stand_Tolerance NOT IN (true, false)"
        ).count()
        assert invalid == 0


# ===================================================================
#  Rectification ↔ Operations relationship
# ===================================================================

class TestSilverRelationships:
    """Vérifie la cohérence entre profiles_operations et profiles_rectification."""

    def test_rectification_keys_in_operations(self, real_silver_profiles_rectification, real_silver_profiles_operations):
        """Chaque (Numero_Cylindre, Numero_Montage) de rectification existe dans operations."""
        rect_keys = real_silver_profiles_rectification.select("Numero_Cylindre", "Numero_Montage").distinct()
        ops_keys = real_silver_profiles_operations.select("Numero_Cylindre", "Numero_Montage").distinct()
        orphans = rect_keys.subtract(ops_keys).count()
        assert orphans == 0, f"{orphans} rectification keys not found in operations"

    def test_operations_mostly_have_rectification(self, real_silver_profiles_operations, real_silver_profiles_rectification):
        """Au moins 95% des opérations ont des données de rectification."""
        ops_keys = real_silver_profiles_operations.select("Numero_Cylindre", "Numero_Montage").distinct()
        rect_keys = real_silver_profiles_rectification.select("Numero_Cylindre", "Numero_Montage").distinct()
        matched = ops_keys.intersect(rect_keys).count()
        total = ops_keys.count()
        pct = matched / total * 100 if total > 0 else 0
        assert pct > 95, f"Only {pct:.1f}% ops have rectification data (expected >95%)"
