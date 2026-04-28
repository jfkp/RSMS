"""test_real_bronze.py — Quality checks on real bronze tables.

Run: pytest mocks/test_real_bronze.py -v
"""
import pytest


# ===================================================================
#  Row counts : CSV vs Bronze
# ===================================================================

class TestBronzeRowCounts:
    """Chaque table bronze doit contenir au moins autant de lignes que le CSV."""

    def test_stands_csv_vs_bronze(self, csv_stands, real_raw_stands):
        csv_n = csv_stands.count()
        brz_n = real_raw_stands.count()
        assert brz_n > 0, "raw_stands is empty"
        assert brz_n >= csv_n - 1, f"Bronze ({brz_n}) lost >1 row vs CSV ({csv_n})"

    def test_mounts_csv_vs_bronze(self, csv_mounts, real_raw_mounts):
        csv_n = csv_mounts.count()
        brz_n = real_raw_mounts.count()
        assert brz_n > 0, "raw_mounts is empty"
        # Mounts: 6 rows lost to CSV parsing (known issue from EDA)
        assert brz_n >= csv_n - 10, f"Bronze ({brz_n}) lost >10 rows vs CSV ({csv_n})"

    def test_manufacters_csv_vs_bronze(self, csv_manufacters, real_raw_manufacters):
        csv_n = csv_manufacters.count()
        brz_n = real_raw_manufacters.count()
        assert brz_n > 0, "raw_manufacters is empty"
        assert brz_n >= csv_n - 1, f"Bronze ({brz_n}) lost >1 row vs CSV ({csv_n})"

    def test_machines_csv_vs_bronze(self, csv_machines, real_raw_machines):
        csv_n = csv_machines.count()
        brz_n = real_raw_machines.count()
        assert brz_n > 0, "raw_machines is empty"
        assert brz_n == csv_n, f"Bronze ({brz_n}) != CSV ({csv_n})"

    def test_sapitems_csv_vs_bronze(self, csv_sapitems, real_raw_sapitems):
        csv_n = csv_sapitems.count()
        brz_n = real_raw_sapitems.count()
        assert brz_n > 0, "raw_sapitems is empty"
        assert brz_n >= csv_n - 1, f"Bronze ({brz_n}) lost >1 row vs CSV ({csv_n})"

    def test_profiles_not_empty(self, real_raw_profiles):
        assert real_raw_profiles.count() > 0, "raw_profiles is empty"


# ===================================================================
#  Schema checks
# ===================================================================

class TestBronzeSchemas:
    """Vérifie que les colonnes clés existent dans chaque table bronze."""

    def test_stands_key_columns(self, real_raw_stands):
        cols = set(real_raw_stands.columns)
        for c in ["Id", "LocalDisplayText", "IsActive", "MinDiameterWorkingRollTop",
                  "MaxDiameterWorkingRollTop", "PassLineTheorical"]:
            assert c in cols, f"Missing column {c} in raw_stands"

    def test_mounts_key_columns(self, real_raw_mounts):
        cols = set(real_raw_mounts.columns)
        for c in ["Id", "DateOfCreation", "TonCoilToProduce", "TonCoilProduced",
                  "RealStartDate", "RealEndDate", "IsValidated"]:
            assert c in cols, f"Missing column {c} in raw_mounts"

    def test_manufacters_key_columns(self, real_raw_manufacters):
        cols = set(real_raw_manufacters.columns)
        for c in ["Id", "GlobalDisplayText", "IsRollManufacturer"]:
            assert c in cols, f"Missing column {c} in raw_manufacters"

    def test_machines_key_columns(self, real_raw_machines):
        cols = set(real_raw_machines.columns)
        for c in ["Id", "LocalDisplayText", "ManufacturerId", "RollMaxDiamCapability"]:
            assert c in cols, f"Missing column {c} in raw_machines"

    def test_sapitems_key_columns(self, real_raw_sapitems):
        cols = set(real_raw_sapitems.columns)
        for c in ["Id", "BusinessItemIdentifier", "LifeDuration", "ManufacturerId"]:
            assert c in cols, f"Missing column {c} in raw_sapitems"


# ===================================================================
#  NULL patterns (from EDA findings)
# ===================================================================

class TestBronzeNullPatterns:
    """Vérifie les patterns de NULLs découverts pendant l'EDA."""

    def test_stands_minwr_mostly_null(self, real_raw_stands):
        """MinWRDiameterBackupChanging: 94% NULL (17/18 en prod)."""
        total = real_raw_stands.count()
        null_n = real_raw_stands.filter("MinWRDiameterBackupChanging IS NULL").count()
        pct = null_n / total * 100 if total > 0 else 0
        assert pct > 80, f"Expected >80% NULL, got {pct:.1f}%"

    def test_mounts_isvalidated_mostly_null(self, real_raw_mounts):
        """IsValidated: 98.2% NULL en prod."""
        total = real_raw_mounts.count()
        null_n = real_raw_mounts.filter("IsValidated IS NULL").count()
        pct = null_n / total * 100 if total > 0 else 0
        assert pct > 90, f"Expected >90% NULL, got {pct:.1f}%"

    def test_manufacters_validity_dates_all_null(self, real_raw_manufacters):
        """StartDateOfValidity / EndDateOfValidity: 100% NULL."""
        total = real_raw_manufacters.count()
        for col in ("StartDateOfValidity", "EndDateOfValidity"):
            non_null = real_raw_manufacters.filter(f"{col} IS NOT NULL").count()
            assert non_null == 0, f"{col}: expected 0 non-null, got {non_null}/{total}"

    def test_machines_serial_all_null(self, real_raw_machines):
        """SerialNumber: 100% NULL."""
        non_null = real_raw_machines.filter("SerialNumber IS NOT NULL").count()
        assert non_null == 0, f"SerialNumber: expected 0 non-null, got {non_null}"

    def test_sapitems_serial_all_null(self, real_raw_sapitems):
        """SAPSerialNumber: 100% NULL."""
        non_null = real_raw_sapitems.filter("SAPSerialNumber IS NOT NULL").count()
        assert non_null == 0, f"SAPSerialNumber: expected 0 non-null, got {non_null}"

    def test_mounts_no_id_zero(self, real_raw_mounts):
        """Pas de Id=0 (fix handle_NULLs appliqué)."""
        zero_ids = real_raw_mounts.filter("Id = 0").count()
        assert zero_ids == 0, f"Found {zero_ids} rows with Id=0 (handle_NULLs bug)"
