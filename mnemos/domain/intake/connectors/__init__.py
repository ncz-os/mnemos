"""Built-in source-intake connectors."""

from mnemos.domain.intake.connectors.local_directory import LocalDirectoryConnector
from mnemos.domain.intake.connectors.single_url import SingleURLConnector

CONNECTORS = {
    LocalDirectoryConnector.name: LocalDirectoryConnector(),
    SingleURLConnector.name: SingleURLConnector(),
}

__all__ = ["CONNECTORS", "LocalDirectoryConnector", "SingleURLConnector"]
