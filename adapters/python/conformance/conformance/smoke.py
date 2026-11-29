"""Workflows for the smoke tests, which run the real engine, CLI and adapter.

Only workflows can be submitted from outside a run, so each wraps the fixture
targets it exercises; a worker hosting the ``conformance`` package serves
them and the tasks they call.
"""

import os

import coflux as cf

from . import consume, echo


@cf.workflow()
def greet(name):
    print(f"greeting {name}")
    cf.log_info("greeted {name}", name=name)
    return f"hello {name}"


@cf.workflow()
def explode():
    raise ValueError("kaboom")


@cf.workflow()
def double_child(x):
    return echo(x) * 2


_resumes = cf.Checkpoint("resumes", default=0)


@cf.workflow()
def resume_count():
    n = _resumes.update(lambda n: n + 1)
    if n < 2:
        cf.suspend()
    return n


@cf.task()
def numbers(n):
    yield from range(n)


@cf.workflow()
def stream_items(n):
    stream = numbers.submit(n).result()
    return consume.submit(stream).result()


@cf.workflow()
def bundle():
    with open("greeting.txt", "w") as f:
        f.write("hello")
    return cf.asset(os.path.abspath("greeting.txt"), name="greeting")
