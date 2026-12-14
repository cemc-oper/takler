"""Takler's package version is only needed by callers that display it."""


def __getattr__(name):
    if name == "__version__":
        from importlib.metadata import PackageNotFoundError, version

        try:
            value = version("takler")
        except PackageNotFoundError:
            pass
        else:
            globals()[name] = value
            return value
    raise AttributeError(name)
