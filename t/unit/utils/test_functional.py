import collections
import functools
import sys
import traceback
from unittest.mock import MagicMock

import pytest
from kombu.utils.functional import lazy

from celery.utils.functional import (DummyContext, first, firstmethod, fun_accepts_kwarg, fun_accepts_kwargs,
                                     fun_takes_argument, head_from_fun, is_numeric_value, lookahead, maybe_list,
                                     mlazy, padlist, regen, seq_concat_item, seq_concat_seq)


def test_DummyContext():
    with DummyContext():
        pass
    with pytest.raises(KeyError):
        with DummyContext():
            raise KeyError()


@pytest.mark.parametrize('items,n,default,expected', [
    (['George', 'Costanza', 'NYC'], 3, None,
     ['George', 'Costanza', 'NYC']),
    (['George', 'Costanza'], 3, None,
     ['George', 'Costanza', None]),
    (['George', 'Costanza', 'NYC'], 4, 'Earth',
     ['George', 'Costanza', 'NYC', 'Earth']),
])
def test_padlist(items, n, default, expected):
    assert padlist(items, n, default=default) == expected


class test_firstmethod:

    def test_AttributeError(self):
        assert firstmethod('foo')([object()]) is None

    def test_handles_lazy(self):

        class A:

            def __init__(self, value=None):
                self.value = value

            def m(self):
                return self.value

        assert 'four' == firstmethod('m')([
            A(), A(), A(), A('four'), A('five')])
        assert 'four' == firstmethod('m')([
            A(), A(), A(), lazy(lambda: A('four')), A('five')])

    def test_propagates_method_attribute_error(self):
        class A:

            def m(self):
                return self.missing_attribute

        with pytest.raises(AttributeError, match='missing_attribute'):
            firstmethod('m')([A()])


def test_first():
    iterations = [0]

    def predicate(value):
        iterations[0] += 1
        if value == 5:
            return True
        return False

    assert first(predicate, range(10)) == 5
    assert iterations[0] == 6

    iterations[0] = 0
    assert first(predicate, range(10, 20)) is None
    assert iterations[0] == 10


def test_lookahead():
    assert list(lookahead(x for x in range(6))) == [(0, 1), (1, 2), (2, 3), (3, 4), (4, 5), (5, None)]


def test_maybe_list():
    assert maybe_list(1) == [1]
    assert maybe_list([1]) == [1]
    assert maybe_list(None) is None


def test_mlazy():
    it = iter(range(20, 30))
    p = mlazy(it.__next__)
    assert p() == 20
    assert p.evaluated
    assert p() == 20
    assert repr(p) == '20'


class test_regen:

    def test_list(self):
        l = [1, 2]
        r = regen(iter(l))
        assert regen(l) is l
        assert r == l
        assert r == l  # again
        assert r.__length_hint__() == 0

        fun, args = r.__reduce__()
        assert fun(*args) == l

    @pytest.fixture
    def g(self):
        return regen(iter(list(range(10))))

    def test_gen(self, g):
        assert g[7] == 7
        assert g[6] == 6
        assert g[5] == 5
        assert g[4] == 4
        assert g[3] == 3
        assert g[2] == 2
        assert g[1] == 1
        assert g[0] == 0
        assert g.data, list(range(10))
        assert g[8] == 8
        assert g[0] == 0

    def test_gen__index_2(self, g):
        assert g[0] == 0
        assert g[1] == 1
        assert g.data == list(range(10))

    def test_gen__index_error(self, g):
        assert g[0] == 0
        with pytest.raises(IndexError):
            g[11]
        assert list(iter(g)) == list(range(10))

    def test_gen__negative_index(self, g):
        assert g[-1] == 9
        assert g[-2] == 8
        assert g[-3] == 7
        assert g[-4] == 6
        assert g[-5] == 5
        assert g[5] == 5
        assert g.data == list(range(10))

        assert list(iter(g)) == list(range(10))

    def test_gen__index_type(self, g):
        class Index:
            def __index__(self):
                return 2

        # anything list accepts, _regen accepts
        assert g[Index()] == 2
        assert g[True] == 1

        for bad_index in ('x', None, 1.0):
            with pytest.raises(TypeError):
                g[bad_index]

        assert list(iter(g)) == list(range(10))

    def test_gen__slice(self, g):
        assert g[:3] == [0, 1, 2]
        assert g[2:5] == [2, 3, 4]
        assert g[7:] == [7, 8, 9]
        assert g[::2] == [0, 2, 4, 6, 8]
        assert g[-3:] == [7, 8, 9]
        assert g[::-1] == list(reversed(range(10)))
        assert g[:] == list(range(10))
        assert g[5:2] == []

        assert list(iter(g)) == list(range(10))

    def test_gen__slice_matches_list(self):
        source = list(range(10))
        for index in (slice(3), slice(2, 5), slice(7, None), slice(None, None, 2),
                      slice(-3, None), slice(None, None, -1), slice(5, 2)):
            assert regen(iter(source))[index] == source[index]
            # regen returns lists untouched, so both paths have to agree
            assert regen(source)[index] == source[index]

    def test_nonzero__does_not_consume_more_than_first_item(self):
        def build_generator():
            yield 1
            pytest.fail("generator should not consume past first item")
            yield 2

        g = regen(build_generator())
        assert bool(g)
        assert g[0] == 1

    def test_nonzero__empty_iter(self):
        assert not regen(iter([]))

    def test_deque(self):
        original_list = [42]
        d = collections.deque(original_list)
        # Confirm that concretising a `regen()` instance repeatedly for an
        # equality check always returns the original list
        g = regen(d)
        assert g == original_list
        assert g == original_list

    def test_repr(self):
        def die():
            raise AssertionError("Generator died")
            yield None

        # Confirm that `regen()` instances are not concretised when represented
        g = regen(die())
        assert "..." in repr(g)

    def test_partial_reconcretisation(self):
        class WeirdIterator():
            def __init__(self, iter_):
                self.iter_ = iter_
                self._errored = False

            def __iter__(self):
                yield from self.iter_
                if not self._errored:
                    try:
                        # This should stop the regen instance from marking
                        # itself as being done
                        raise AssertionError("Iterator errored")
                    finally:
                        self._errored = True

        original_list = list(range(42))
        g = regen(WeirdIterator(original_list))
        iter_g = iter(g)
        for e in original_list:
            assert e == next(iter_g)
        with pytest.raises(AssertionError, match="Iterator errored"):
            next(iter_g)
        assert getattr(g, "_regen__done") is False
        # Re-iterating replays the cached elements and re-raises the same
        # error: a repeatable base must not be pulled from again (#6794),
        # which used to duplicate every element it had already yielded.
        iter_g = iter(g)
        for e in original_list:
            assert next(iter_g) == e
        with pytest.raises(AssertionError, match="Iterator errored"):
            next(iter_g)
        assert getattr(g, "_regen__done") is False

    def test_replayed_error_traceback_does_not_grow(self):
        def gen():
            yield 1
            raise ValueError('boom')

        g = regen(gen())
        lengths = []
        for _ in range(3):
            with pytest.raises(ValueError, match='boom') as exc_info:
                list(g)
            lengths.append(len(traceback.extract_tb(exc_info.value.__traceback__)))

        assert lengths[1] == lengths[2]

    def test_getitem_after_mid_iteration_error(self):
        class ExplodingList:
            def __init__(self, items):
                self.items = items

            def __iter__(self):
                yield from self.items
                raise AssertionError("Iterator errored")

        g = regen(ExplodingList([1, 2, 3]))
        with pytest.raises(AssertionError, match="Iterator errored"):
            g[5]
        assert getattr(g, "_regen__consumed") == [1, 2, 3]
        # Indexing again must re-raise the recorded error instead of pulling
        # from the repeatable base once more, which would duplicate the
        # cached elements in __lookahead_consume() (#6794).
        with pytest.raises(AssertionError, match="Iterator errored"):
            g[5]
        assert getattr(g, "_regen__consumed") == [1, 2, 3]

    def test_data_after_mid_iteration_error(self):
        class ExplodingList:
            def __init__(self, items):
                self.items = items

            def __iter__(self):
                yield from self.items
                raise AssertionError("Iterator errored")

        g = regen(ExplodingList([1, 2, 3]))
        with pytest.raises(AssertionError, match="Iterator errored"):
            g.data
        assert getattr(g, "_regen__consumed") == [1, 2, 3]
        # Accessing .data again must re-raise the recorded error instead of
        # extending the cache a second time, which used to duplicate every
        # element (#6794).
        with pytest.raises(AssertionError, match="Iterator errored"):
            g.data
        assert getattr(g, "_regen__consumed") == [1, 2, 3]

    def test_data_concretises_without_error(self):
        g = regen(x for x in [1, 2, 3])
        assert g.data == [1, 2, 3]
        assert getattr(g, "_regen__done") is True
        # The cache is already complete, so a second access is a no-op.
        assert g.data == [1, 2, 3]

    def test_length_hint_passthrough(self, g):
        assert g.__length_hint__() == 10

    def test_getitem_repeated(self, g):
        halfway_idx = g.__length_hint__() // 2
        assert g[halfway_idx] == halfway_idx
        # These are now concretised so they should be returned without any work
        assert g[halfway_idx] == halfway_idx
        for i in range(halfway_idx + 1):
            assert g[i] == i
        # This should only need to concretise one more element
        assert g[halfway_idx + 1] == halfway_idx + 1

    def test_done_does_not_lag(self, g):
        """
        Don't allow regen to return from `__iter__()` and check `__done`.
        """
        # The range we zip with here should ensure that the `regen.__iter__`
        # call never gets to return since we never attempt a failing `next()`
        len_g = g.__length_hint__()
        for i, __ in zip(range(len_g), g):
            assert getattr(g, "_regen__done") is (i == len_g - 1)
        # Just for sanity, check against a specific `bool` here
        assert getattr(g, "_regen__done") is True

    def test_iter_does_not_look_ahead_over_concretised_items(self):
        pulled = []

        def build_generator():
            for i in range(5):
                pulled.append(i)
                yield i

        g = regen(build_generator())
        assert g[0] == 0
        assert pulled == [0, 1]
        it = iter(g)
        assert next(it) == 0
        assert next(it) == 1
        # Yielding what's already concretised must not pull any further from
        # the generator, chord headers rely on this being lazy (#3021).
        assert pulled == [0, 1]
        assert next(it) == 2
        assert pulled == [0, 1, 2, 3]

    def test_iter_survives_len_during_iteration(self, g):
        # `len()` concretises the rest of the generator midway through the
        # loop, which must not cut the in-progress iteration short.
        assert [(x, len(g)) for x in g] == [(i, 10) for i in range(10)]

    def test_iter_survives_getitem_during_iteration(self, g):
        assert [(x, g[-1]) for x in g] == [(i, 9) for i in range(10)]

    def test_map_during_cached_iteration(self):
        g = regen(i for i in range(4))
        if g:  # Primes the cache.
            for value in g:
                if value == 0:
                    g.map(lambda x: x + 10)
        assert list(g) == [10, 11, 12, 13]

    def test_iter_survives_source_iter_consuming_cache(self):
        class Iterator:
            def __init__(self):
                self.values = iter([1, 2])
                self.started = False

            def __iter__(self):
                if not self.started:
                    self.started = True
                    len(g)
                return self

            def __next__(self):
                return next(self.values)

        g = regen(Iterator())
        assert list(iter(g)) == [1, 2]

    def test_nested_iter(self, g):
        assert [(a, b) for a in g for b in g] == [
            (a, b) for a in range(10) for b in range(10)
        ]

    def test_lookahead_consume(self, subtests):
        """
        Confirm that regen looks ahead by a single item as expected.
        """
        def g():
            yield from ["foo", "bar"]
            raise pytest.fail("This should never be reached")

        with subtests.test(msg="bool does not overconsume"):
            assert bool(regen(g()))
        with subtests.test(msg="getitem 0th does not overconsume"):
            assert regen(g())[0] == "foo"
        with subtests.test(msg="single iter does not overconsume"):
            assert next(iter(regen(g()))) == "foo"

        class ExpectedException(BaseException):
            pass

        def g2():
            yield from ["foo", "bar"]
            raise ExpectedException()

        with subtests.test(msg="getitem 1th does overconsume"):
            r = regen(g2())
            with pytest.raises(ExpectedException):
                r[1]
            # Confirm that the item was concretised anyway
            assert r[1] == "bar"
        with subtests.test(msg="full iter does overconsume"):
            r = regen(g2())
            with pytest.raises(ExpectedException):
                for _ in r:
                    pass
            # Confirm that the items were concretised anyway
            assert r == ["foo", "bar"]
        with subtests.test(msg="data access does overconsume"):
            r = regen(g2())
            with pytest.raises(ExpectedException):
                r.data
            # Confirm that the items were concretised anyway
            assert r == ["foo", "bar"]


class test_head_from_fun:

    def test_from_cls(self):
        class X:
            def __call__(x, y, kwarg=1):
                pass

        g = head_from_fun(X())
        with pytest.raises(TypeError):
            g(1)
        g(1, 2)
        g(1, 2, kwarg=3)

    def test_from_fun(self):
        def f(x, y, kwarg=1):
            pass
        g = head_from_fun(f)
        with pytest.raises(TypeError):
            g(1)
        g(1, 2)
        g(1, 2, kwarg=3)

    def test_regression_3678(self):
        local = {}
        fun = ('def f(foo, *args, bar="", **kwargs):'
               '    return foo, args, bar')
        exec(fun, {}, local)

        g = head_from_fun(local['f'])
        g(1)
        g(1, 2, 3, 4, bar=100)
        with pytest.raises(TypeError):
            g(bar=100)

    def test_from_fun_with_hints(self):
        local = {}
        fun = ('def f_hints(x: int, y: int, kwarg: int=1):'
               '    pass')
        exec(fun, {}, local)
        f_hints = local['f_hints']

        g = head_from_fun(f_hints)
        with pytest.raises(TypeError):
            g(1)
        g(1, 2)
        g(1, 2, kwarg=3)

    def test_from_fun_forced_kwargs(self):
        local = {}
        fun = ('def f_kwargs(*, a, b="b", c=None):'
               '    return')
        exec(fun, {}, local)
        f_kwargs = local['f_kwargs']

        g = head_from_fun(f_kwargs)
        with pytest.raises(TypeError):
            g(1)

        g(a=1)
        g(a=1, b=2)
        g(a=1, b=2, c=3)

    def test_classmethod(self):
        class A:
            @classmethod
            def f(cls, x):
                return x

        fun = head_from_fun(A.f, bound=False)
        assert fun(A, 1) == 1

        fun = head_from_fun(A.f, bound=True)
        assert fun(1) == 1

    def test_kwonly_required_args(self):
        local = {}
        fun = ('def f_kwargs_required(*, a="a", b, c=None):'
               '    return')
        exec(fun, {}, local)
        f_kwargs_required = local['f_kwargs_required']
        g = head_from_fun(f_kwargs_required)

        with pytest.raises(TypeError):
            g(1)

        with pytest.raises(TypeError):
            g(a=1)

        with pytest.raises(TypeError):
            g(c=1)

        with pytest.raises(TypeError):
            g(a=2, c=1)

        g(b=3)

    @pytest.mark.skipif(sys.version_info < (3, 14), reason="PEP 649 deferred annotations require Python 3.14+")
    def test_type_checking_annotation(self):
        # Regression test for https://github.com/celery/celery/discussions/10099
        # On Python 3.14+, annotations are deferred (PEP 649). Functions with
        # annotations referencing TYPE_CHECKING-only types must not raise NameError.
        local = {}
        exec('def f(args: Sequence[str], x: int = 0): return args', {}, local)
        f = local['f']

        g = head_from_fun(f)
        with pytest.raises(TypeError):
            g()
        g(1)
        g(1, 2)

    def test_wraps_variadic_wrapper(self):
        # Regression test: head_from_fun should introspect the callable it was
        # handed, not the original function referenced via __wrapped__. This
        # matters for tasks defined via functools.wraps over a variadic wrapper
        # (a common pattern for DI decorators that inject extra kwargs at call
        # time). inspect.getfullargspec ignores __wrapped__; inspect.signature
        # follows it by default, so the Python 3.14 _getfullargspec shim must
        # pass follow_wrapped=False to preserve the documented behaviour.
        from functools import wraps

        def inner(x, y, app, sa_session, kwarg=1):
            pass

        @wraps(inner)
        def wrapper(*args, **kwds):
            pass

        g = head_from_fun(wrapper)
        # The wrapper accepts anything; head_from_fun should see its signature,
        # not inner's (which would require app/sa_session as positional args).
        g()
        g(1)
        g(1, 2, 3)
        g(anything=1, at=2, all=3)


class test_fun_takes_argument:

    def test_starkwargs(self):
        assert fun_takes_argument('foo', lambda **kw: 1)

    def test_named(self):
        assert fun_takes_argument('foo', lambda a, foo, bar: 1)

        def fun(a, b, c, d):
            return 1

        assert fun_takes_argument('foo', fun, position=4)

    def test_starargs(self):
        assert fun_takes_argument('foo', lambda a, *args: 1)

    def test_does_not(self):
        assert not fun_takes_argument('foo', lambda a, bar, baz: 1)
        assert not fun_takes_argument('foo', lambda: 1)

        def fun(a, b, foo):
            return 1

        assert not fun_takes_argument('foo', fun, position=4)


@pytest.mark.parametrize('a,b,expected', [
    ((1, 2, 3), [4, 5], (1, 2, 3, 4, 5)),
    ((1, 2), [3, 4, 5], [1, 2, 3, 4, 5]),
    ([1, 2, 3], (4, 5), [1, 2, 3, 4, 5]),
    ([1, 2], (3, 4, 5), (1, 2, 3, 4, 5)),
])
def test_seq_concat_seq(a, b, expected):
    res = seq_concat_seq(a, b)
    assert type(res) is type(expected)
    assert res == expected


@pytest.mark.parametrize('a,b,expected', [
    ((1, 2, 3), 4, (1, 2, 3, 4)),
    ([1, 2, 3], 4, [1, 2, 3, 4]),
])
def test_seq_concat_item(a, b, expected):
    res = seq_concat_item(a, b)
    assert type(res) is type(expected)
    assert res == expected


class StarKwargsCallable:

    def __call__(self, **kwargs):
        return 1


class StarArgsStarKwargsCallable:

    def __call__(self, *args, **kwargs):
        return 1


class StarArgsCallable:

    def __call__(self, *args):
        return 1


class ArgsCallable:

    def __call__(self, a, b):
        return 1


class ArgsStarKwargsCallable:

    def __call__(self, a, b, **kwargs):
        return 1


class PartialCallDunder:

    __call__ = staticmethod(functools.partial(lambda *args, **kwargs: 1))


class test_fun_accepts_kwargs:

    @pytest.mark.parametrize('fun', [
        lambda a, b, **kwargs: 1,
        lambda *args, **kwargs: 1,
        lambda foo=1, **kwargs: 1,
        StarKwargsCallable(),
        StarArgsStarKwargsCallable(),
        ArgsStarKwargsCallable(),
    ])
    def test_accepts(self, fun):
        assert fun_accepts_kwargs(fun)

    @pytest.mark.parametrize('fun', [
        lambda a: 1,
        lambda a, b: 1,
        lambda *args: 1,
        lambda a, kw1=1, kw2=2: 1,
        StarArgsCallable(),
        ArgsCallable(),
    ])
    def test_rejects(self, fun):
        assert not fun_accepts_kwargs(fun)

    @pytest.mark.skipif(sys.version_info < (3, 14), reason="PEP 649 deferred annotations require Python 3.14+")
    def test_type_checking_annotation(self):
        # Regression test for https://github.com/celery/celery/discussions/10099
        # On Python 3.14+, annotations are deferred (PEP 649). Calling
        # fun_accepts_kwargs on a function whose annotations reference
        # TYPE_CHECKING-only types must not raise NameError.
        #
        # This reproduces the failure seen with on_after_finalize.connect:
        #   def setup_periodic_tasks(sender: Celery, **kwargs: object) -> None: ...
        # where 'Celery' is only imported under TYPE_CHECKING.
        local = {}
        exec('def f(sender: Celery, **kwargs: object) -> None: pass', {}, local)
        f = local['f']
        assert fun_accepts_kwargs(f) is True

        exec('def g(sender: Celery) -> None: pass', {}, local)
        g = local['g']
        assert fun_accepts_kwargs(g) is False


class test_fun_accepts_kwarg:

    @pytest.mark.parametrize('name,fun', [
        ('run_id', lambda a, b, run_id=None: 1),
        ('run_id', lambda a, b, **kwargs: 1),
        ('run_id', lambda run_id: 1),
        ('run_id', StarKwargsCallable()),
        ('run_id', StarArgsStarKwargsCallable()),
        ('run_id', ArgsStarKwargsCallable()),
        ('other', lambda other=None: 1),
        # Callables that cannot be inspected are assumed to accept it.
        ('run_id', MagicMock()),
        ('run_id', PartialCallDunder()),
    ])
    def test_accepts(self, name, fun):
        assert fun_accepts_kwarg(name, fun)

    @pytest.mark.parametrize('name,fun', [
        ('run_id', lambda a, b: 1),
        ('run_id', lambda a, run_idx=None: 1),
        # *args alone cannot receive a keyword argument.
        ('run_id', lambda *args: 1),
        ('run_id', StarArgsCallable()),
        ('run_id', ArgsCallable()),
        # Positional-only parameters cannot be passed by keyword.
        ('run_id', lambda run_id=None, /: 1),
        # Builtins that cannot be introspected do not accept it.
        ('run_id', len),
        ('run_id', iter),
    ])
    def test_rejects(self, name, fun):
        assert not fun_accepts_kwarg(name, fun)


@pytest.mark.parametrize('value,expected', [
    (5, True),
    (5.0, True),
    (0, True),
    (0.0, True),
    (True, False),
    ('value', False),
    ('5', False),
    ('5.0', False),
    (None, False),
])
def test_is_numeric_value(value, expected):
    res = is_numeric_value(value)
    assert type(res) is type(expected)
    assert res == expected
