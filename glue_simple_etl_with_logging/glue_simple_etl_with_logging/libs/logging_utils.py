import logging, sys

class CorrelationIdFilter(logging.Filter):
    def __init__(self, correlation_id):
        super().__init__()
        self.correlation_id = correlation_id

    def filter(self, record):
        record.correlation_id = self.correlation_id
        return True

def get_logger(name, correlation_id):
    logger = logging.getLogger(name)
    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        formatter = logging.Formatter("%(asctime)s | %(levelname)s | corr_id=%(correlation_id)s | %(message)s")
        handler.setFormatter(formatter)
        handler.addFilter(CorrelationIdFilter(correlation_id))
        logger.addHandler(handler)
        logger.setLevel(logging.INFO)
    return logger
