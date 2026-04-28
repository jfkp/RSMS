"""RSMS mock data package for pipeline testing."""
try:
    from mocks.mock_data import get_all_mocks  # noqa: F401
except (ImportError, ModuleNotFoundError):
    try:
        from .mock_data import get_all_mocks  # noqa: F401
    except ImportError:
        pass
