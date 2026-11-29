def pytest_collection_modifyitems(items):
    """Record the first paragraph of each test's docstring as a ``doc``
    property, which ``--junitxml`` writes out, so that the test report can
    say what a test checks rather than repeat its name.
    """
    for item in items:
        doc = getattr(getattr(item, "obj", None), "__doc__", None)
        if doc:
            summary = " ".join(doc.strip().split("\n\n")[0].split())
            item.user_properties.append(("doc", summary))
