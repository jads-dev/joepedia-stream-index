import logging

from .. import metadata


def getLogger() -> logging.Logger:
    return logging.getLogger(metadata.name)
