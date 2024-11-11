

class PipelineException(Exception):
    pass

class ErrorThresholdExceeded(PipelineException):
    pass

class PipelineAborted(PipelineException):
    pass

class TaskTimeout(PipelineException):
    pass

class TaskDependencyError(PipelineException):
    pass