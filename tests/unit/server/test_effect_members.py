"""Compare the allocation-saving check with a fresh full class fingerprint."""

import pytest

from takler._run_effect import fingerprint, matches_class


def replacement(self, argument=None, *, option=None):
    return argument


@pytest.mark.parametrize(
    "change",
    [
        lambda cls: setattr(cls.method, "__code__", replacement.__code__),
        lambda cls: setattr(cls.method, "__defaults__", tuple([None])),
        lambda cls: setattr(cls.method, "__kwdefaults__", {"option": None}),
        lambda cls: setattr(cls.method, "tag", True),
        lambda cls: setattr(cls.method, "__wrapped__", cls.method),
        lambda cls: cls.method.__dict__.update({1: "non-string"}),
        lambda cls: setattr(cls.key.fget, "__code__", replacement.__code__),
        lambda cls: setattr(cls.key.fset, "__defaults__", (1,)),
        lambda cls: setattr(cls.factory, "__code__", replacement.__code__),
        lambda cls: setattr(cls.build.__func__, "__code__", replacement.__code__),
        lambda cls: setattr(cls.wrapped.__wrapped__, "__code__", replacement.__code__),
        lambda cls: delattr(cls.wrapped, "__wrapped__"),
        lambda cls: setattr(cls, "method", property(replacement)),
        lambda cls: setattr(cls, "key", replacement),
        lambda cls: setattr(cls, "wrapped", object()),
        lambda cls: setattr(cls, "other", replacement),
        lambda cls: delattr(cls, "method"),
    ],
)
def test_members_recheck_inherited_methods_and_in_place_edits(change):
    class Base:
        def method(self, argument=None, *, option=None):
            return option

        @property
        def key(self):
            return None

        @key.setter
        def key(self, value):
            pass

        @staticmethod
        def factory():
            pass

        @classmethod
        def build(cls):
            pass

        def wrapped(self):
            pass

        wrapped.__wrapped__ = lambda: None

    class Child(Base):
        pass

    expected = fingerprint(Child)
    assert matches_class(Child, expected)
    change(Base)
    assert fingerprint(Child) != expected
    assert not matches_class(Child, expected)


def test_same_member_count_cannot_hide_a_rename_or_call_extension_equality():
    class ExtensionType(type):
        def __eq__(self, other):
            raise AssertionError("extension type equality called during qualification")

    class Extension(metaclass=ExtensionType):
        def __eq__(self, other):
            raise AssertionError("extension equality called during qualification")

    class Subject:
        key = Extension()

    expected = fingerprint(Subject)
    assert matches_class(Subject, expected)
    original = Subject.key
    Subject.key = Extension()
    assert not matches_class(Subject, expected)
    del Subject.key
    Subject.other = original
    assert not matches_class(Subject, expected)
    del Subject.other
    Subject.key = original
    assert matches_class(Subject, expected)


def test_member_checks_preserve_wrapper_cycles_and_ignored_class_caches():
    class Subject:
        def wrapped(self):
            pass

        __slots__ = ("data",)

    Subject.wrapped.__wrapped__ = Subject.wrapped
    expected = fingerprint(Subject)
    Subject.__slotnames__ = ["data"]
    assert matches_class(Subject, expected)
    assert fingerprint(Subject) == expected
    Subject.wrapped.__wrapped__ = replacement
    assert not matches_class(Subject, expected)
    assert fingerprint(Subject) != expected
