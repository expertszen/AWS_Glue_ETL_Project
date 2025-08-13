class ETLError(Exception):
    def __init__(self, message, stage=None):
        super().__init__(message)
        self.stage = stage

def stage_handler(stage):
    def decorator(func):
        def wrapper(*args, **kwargs):
            try:
                return func(*args, **kwargs)
            except ETLError:
                raise
            except Exception as e:
                raise ETLError(f"{stage} failed: {str(e)}", stage)
        return wrapper
    return decorator
