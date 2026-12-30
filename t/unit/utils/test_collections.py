import pickle
import sys
import threading
from collections.abc import Mapping
from copy import copy
from itertools import count
from time import monotonic
from unittest.mock import Mock, patch

import pytest
from billiard.einfo import ExceptionInfo

import t.skip
from celery.app.utils import _new_key_to_old, _old_key_to_new
from celery.utils.collections import (AttributeDict, BufferMap, ChainMap, ConfigurationView, DictAttribute,
                                      LimitedSet, Messagebuffer, OrderedDict)
from celery.utils.objects import Bunch


class test_DictAttribute:

    def test_get_set_keys_values_items(self):
        x = DictAttribute(Bunch())
        x['foo'] = 'The quick brown fox'
        assert x['foo'] == 'The quick brown fox'
        assert x['foo'] == x.obj.foo
        assert x.get('foo') == 'The quick brown fox'
        assert x.get('bar') is None
        with pytest.raises(KeyError):
            x['bar']
        x.foo = 'The quick yellow fox'
        assert x['foo'] == 'The quick yellow fox'
        assert ('foo', 'The quick yellow fox') in list(x.items())
        assert 'foo' in list(x.keys())
        assert 'The quick yellow fox' in list(x.values())

    def test_setdefault(self):
        x = DictAttribute(Bunch())
        x.setdefault('foo', 'NEW')
        assert x['foo'] == 'NEW'
        x.setdefault('foo', 'XYZ')
        assert x['foo'] == 'NEW'

    def test_contains(self):
        x = DictAttribute(Bunch())
        x['foo'] = 1
        assert 'foo' in x
        assert 'bar' not in x

    def test_items(self):
        obj = Bunch(attr1=1)
        x = DictAttribute(obj)
        x['attr2'] = 2
        assert x['attr1'] == 1
        assert x['attr2'] == 2


class test_ConfigurationView:

    @pytest.mark.parametrize('copy_fun', [lambda view: view.copy(), copy])
    @pytest.mark.parametrize('default_count', [0, 1, 2, 4])
    def test_copy(self, copy_fun, default_count):
        nested = []
        defaults = [{'default': index} for index in range(default_count)]
        view = ConfigurationView({'changed': 1, 'nested': nested}, defaults)

        copied = copy_fun(view)

        assert dict(copied) == dict(view)
        assert copied is not view
        assert copied.changes is not view.changes
        assert copied.nested is nested
        assert copied.defaults is not view.defaults
        for original, duplicate in zip(view.defaults, copied.defaults):
            assert duplicate is original
        copied.changed = 2
        assert view.changed == 1
        copied.add_defaults({'additional': 3})
        assert 'additional' not in view
        if defaults:
            defaults[0]['default'] = 10
            assert copied.default == view.default == 10

    @pytest.mark.parametrize('copy_fun', [lambda view: view.copy(), copy])
    def test_copy_preserves_key_conversions(self, copy_fun):
        view = ConfigurationView(
            {'CELERY_ALWAYS_EAGER': True},
            [{'CELERY_TASK_DEFAULT_QUEUE': 'custom'}],
            keys=(_old_key_to_new, _new_key_to_old), prefix='CELERY',
        )

        copied = copy_fun(view)

        assert copied.task_always_eager is True
        assert copied.task_default_queue == 'custom'
        copied.task_always_eager = False
        assert copied.task_always_eager is False
        assert view.task_always_eager is True
        assert 'task_default_queue' in copied
        assert copied.prefix == view.prefix
        assert copied._keys == view._keys

    @pytest.mark.parametrize('copy_fun', [lambda view: view.copy(), copy])
    def test_copy_preserves_key_t(self, copy_fun):
        view = ConfigurationView({'FOO': 1})
        view.__dict__['key_t'] = str.upper

        copied = copy_fun(view)

        assert copied['foo'] == 1
        copied['bar'] = 2
        assert copied.changes['BAR'] == 2

    @pytest.mark.parametrize('copy_fun', [lambda view: view.copy(), copy])
    def test_copy_does_not_share_observers(self, copy_fun):
        view = ConfigurationView({'foo': 1})
        callback = Mock()
        view.bind_to(callback)

        copied = copy_fun(view)
        copied.update(foo=2)

        callback.assert_not_called()
        view.update(foo=3)
        callback.assert_called_once_with(foo=3)

    def setup_method(self):
        self.view = ConfigurationView(
            {'changed_key': 1, 'both': 2},
            [
                {'default_key': 1, 'both': 1},
            ],
        )

    def test_setdefault(self):
        self.view.setdefault('both', 36)
        assert self.view['both'] == 2
        self.view.setdefault('new', 36)
        assert self.view['new'] == 36

    def test_get(self):
        assert self.view.get('both') == 2
        sp = object()
        assert self.view.get('nonexisting', sp) is sp

    def test_getitem_respects_map_order(self):
        # Changes are searched before defaults.
        view = ConfigurationView(
            {'foo': 1},
            [{'CELERY_FOO': 2}],
            prefix='CELERY',
        )
        assert view['foo'] == 1

        # Default mappings are also searched in order.
        view = ConfigurationView(
            {},
            [{'foo': 1}, {'CELERY_FOO': 2}],
            prefix='CELERY',
        )
        assert view['foo'] == 1

        # An old key in an earlier map wins over a new key in a later map.
        view = ConfigurationView(
            {'CELERY_ALWAYS_EAGER': 1},
            [{'task_always_eager': 2}],
            keys=(_old_key_to_new, _new_key_to_old),
        )
        assert view['task_always_eager'] == 1

        # The same applies when the earlier map uses the new key.
        view = ConfigurationView(
            {'task_always_eager': 1},
            [{'CELERY_ALWAYS_EAGER': 2}],
            keys=(_old_key_to_new, _new_key_to_old),
        )
        assert view['CELERY_ALWAYS_EAGER'] == 1

    def test_missing_key_with_prefix(self):
        view = ConfigurationView({}, prefix='celery')
        with pytest.raises(KeyError) as exc_info:
            view['nonexisting']
        assert exc_info.value.args[0] == (
            "Key not found: 'nonexisting' (with prefix: 'celery_nonexisting')"
        )

    def test_update(self):
        changes = dict(self.view.changes)
        self.view.update(a=1, b=2, c=3)
        assert self.view.changes == dict(changes, a=1, b=2, c=3)

    def test_swap_with_keys(self):
        view = ConfigurationView({})
        other = ConfigurationView(
            {'task_always_eager': 1},
            keys=(_old_key_to_new, _new_key_to_old),
        )
        assert other['CELERY_ALWAYS_EAGER'] == 1

        view.swap_with(other)
        assert view['CELERY_ALWAYS_EAGER'] == 1

    def test_contains(self):
        assert 'changed_key' in self.view
        assert 'default_key' in self.view
        assert 'new' not in self.view

    def test_contains_with_keys(self):
        view = ConfigurationView(
            {'task_always_eager': 1},
            keys=(_old_key_to_new, _new_key_to_old),
        )

        assert view['CELERY_ALWAYS_EAGER'] == 1
        assert 'CELERY_ALWAYS_EAGER' in view

    def test_contains_applies_key_t(self):
        view = ConfigurationView({'FOO': 1})
        view.__dict__['key_t'] = str.upper

        assert view['foo'] == 1
        assert 'foo' in view

    def test_repr(self):
        assert 'changed_key' in repr(self.view)
        assert 'default_key' in repr(self.view)

    def test_iter(self):
        expected = {
            'changed_key': 1,
            'default_key': 1,
            'both': 2,
        }
        assert dict(self.view.items()) == expected
        assert sorted(list(iter(self.view))) == sorted(list(expected.keys()))
        assert sorted(list(self.view.keys())) == sorted(list(expected.keys()))
        assert (sorted(list(self.view.values())) ==
                sorted(list(expected.values())))
        assert 'changed_key' in list(self.view.keys())
        assert 2 in list(self.view.values())
        assert ('both', 2) in list(self.view.items())

    def test_add_defaults_dict(self):
        defaults = {'foo': 10}
        self.view.add_defaults(defaults)
        assert self.view.foo == 10

    def test_add_defaults_object(self):
        defaults = Bunch(foo=10)
        self.view.add_defaults(defaults)
        assert self.view.foo == 10

    def test_clear(self):
        self.view.clear()
        assert self.view.both == 1
        assert 'changed_key' not in self.view

    def test_bool(self):
        assert bool(self.view)
        self.view.maps[:] = []
        assert not bool(self.view)

    def test_len(self):
        assert len(self.view) == 3
        self.view.KEY = 33
        assert len(self.view) == 4
        self.view.clear()
        assert len(self.view) == 2

    def test_isa_mutable_mapping(self):
        from collections.abc import MutableMapping
        assert issubclass(ConfigurationView, MutableMapping)


class test_ExceptionInfo:

    def test_exception_info(self):

        try:
            raise LookupError('The quick brown fox jumps...')
        except Exception:
            einfo = ExceptionInfo()
            assert str(einfo) == einfo.traceback
            assert isinstance(einfo.exception.exc, LookupError)
            assert einfo.exception.exc.args == ('The quick brown fox jumps...',)
            assert einfo.traceback

            assert repr(einfo)


@t.skip.if_win32
class test_LimitedSet:

    def test_add(self):
        s = LimitedSet(maxlen=2)
        s.add('foo')
        s.add('bar')
        for n in 'foo', 'bar':
            assert n in s
        s.add('baz')
        for n in 'bar', 'baz':
            assert n in s
        assert 'foo' not in s

        s = LimitedSet(maxlen=10)
        for i in range(150):
            s.add(i)
        assert len(s) <= 10

        # make sure heap is not leaking:
        assert len(s._heap) < len(s) * (
            100. + s.max_heap_percent_overload) / 100

    def test_purge(self):
        # purge now enforces rules
        # can't purge(1) now. but .purge(now=...) still works
        s = LimitedSet(maxlen=10)
        [s.add(i) for i in range(10)]
        s.maxlen = 2
        s.purge()
        assert len(s) == 2

        # expired
        s = LimitedSet(maxlen=10, expires=1)
        [s.add(i) for i in range(10)]
        s.maxlen = 2
        s.purge(now=monotonic() + 100)
        assert len(s) == 0

        # not expired
        s = LimitedSet(maxlen=None, expires=1)
        [s.add(i) for i in range(10)]
        s.maxlen = 2
        s.purge(now=lambda: monotonic() - 100)
        assert len(s) == 2

        # expired -> minsize
        s = LimitedSet(maxlen=10, minlen=10, expires=1)
        [s.add(i) for i in range(20)]
        s.minlen = 3
        s.purge(now=monotonic() + 3)
        assert s.minlen == len(s)
        assert len(s._heap) <= s.maxlen * (
            100. + s.max_heap_percent_overload) / 100

    def test_add_orders_items_within_the_clock_resolution(self):
        s = LimitedSet(maxlen=10)
        s.add('b', now=1.0)
        s.add(1, now=1.0)  # no comparison between the items themselves
        s.add('a', now=1.0)
        assert list(s) == ['b', 1, 'a']
        assert s.pop() == 'b'

    def test_add_at_time_zero(self):
        s = LimitedSet(maxlen=10, expires=1)
        s.add('foo', now=0)
        assert s.as_dict()['foo'] == 0
        assert pickle.loads(pickle.dumps(s)) == s
        s.purge(now=2)
        assert 'foo' not in s

    def test_update_from_another_clock(self):
        # The stamps of a set built on another host are not comparable
        # with ours; merging its items stamps them with the local clock,
        # merging the set or its dict keeps the stamps.
        other = LimitedSet(maxlen=10)
        other.add('foo', now=monotonic() + 10 ** 6)
        s = LimitedSet(maxlen=10)
        s.update(list(other))
        assert s.as_dict()['foo'] <= monotonic()
        s = LimitedSet(maxlen=10)
        s.update(other)
        assert s.as_dict()['foo'] == other.as_dict()['foo']

    def test_eq(self):
        s = LimitedSet(maxlen=2)
        s.add('foo')
        assert s == pickle.loads(pickle.dumps(s))
        assert s != LimitedSet(maxlen=2)
        assert s != {'foo'}

    def test_pickleable(self):
        s = LimitedSet(maxlen=2)
        s.add('foo')
        s.add('bar')
        assert pickle.loads(pickle.dumps(s)) == s

    def test_iter(self):
        s = LimitedSet(maxlen=3)
        items = ['foo', 'bar', 'baz', 'xaz']
        for item in items:
            s.add(item)
        l = list(iter(s))
        for item in items[1:]:
            assert item in l
        assert 'foo' not in l
        assert l == items[1:], 'order by insertion time'

    def test_repr(self):
        s = LimitedSet(maxlen=2)
        items = 'foo', 'bar'
        for item in items:
            s.add(item)
        assert 'LimitedSet(' in repr(s)

    def test_discard(self):
        s = LimitedSet(maxlen=2)
        s.add('foo')
        s.discard('foo')
        assert 'foo' not in s
        assert len(s._data) == 0
        s.discard('foo')

    def test_clear(self):
        s = LimitedSet(maxlen=2)
        s.add('foo')
        s.add('bar')
        assert len(s) == 2
        s.clear()
        assert not s

    def test_update(self):
        s1 = LimitedSet(maxlen=2)
        s1.add('foo')
        s1.add('bar')

        s2 = LimitedSet(maxlen=2)
        s2.update(s1)
        assert sorted(list(s2)) == ['bar', 'foo']

        s2.update(['bla'])
        assert sorted(list(s2)) == ['bar', 'bla']

        s2.update(['do', 're'])
        assert sorted(list(s2)) == ['do', 're']
        s1 = LimitedSet(maxlen=10, expires=None)
        s2 = LimitedSet(maxlen=10, expires=None)
        s3 = LimitedSet(maxlen=10, expires=None)
        s4 = LimitedSet(maxlen=10, expires=None)
        s5 = LimitedSet(maxlen=10, expires=None)
        for i in range(12):
            s1.add(i)
            s2.add(i * i)
        s3.update(s1)
        s3.update(s2)
        s4.update(s1.as_dict())
        s4.update(s2.as_dict())
        s5.update(s1._data)  # revoke is using this
        s5.update(s2._data)
        assert s3 == s4
        assert s3 == s5
        s2.update(s4)
        s4.update(s2)
        assert s2 == s4

    def test_iterable_and_ordering(self):
        s = LimitedSet(maxlen=35, expires=None)
        clock = count(1)
        for i in reversed(range(15)):
            s.add(i, now=next(clock))
        j = 40
        for i in s:
            assert i < j  # each item is smaller and smaller
            j = i
        assert i == 0  # last item is zero

    def test_pop_and_ordering_again(self):
        s = LimitedSet(maxlen=5)
        for i in range(10):
            s.add(i)
        j = -1
        for _ in range(5):
            i = s.pop()
            assert j < i
        i = s.pop()
        assert i is None

    def test_as_dict(self):
        s = LimitedSet(maxlen=2)
        s.add('foo')
        assert isinstance(s.as_dict(), Mapping)

    def test_add_removes_duplicate_from_small_heap(self):
        s = LimitedSet(maxlen=2)
        s.add('foo')
        s.add('foo')
        s.add('foo')
        assert len(s) == 1
        assert len(s._data) == 1
        assert len(s._heap) == 1

    def test_add_removes_duplicate_from_big_heap(self):
        s = LimitedSet(maxlen=1000)
        [s.add(i) for i in range(2000)]
        assert len(s) == 1000
        [s.add('foo') for i in range(1000)]
        # heap is refreshed when 15% larger than _data
        assert len(s._heap) < 1150
        [s.add('foo') for i in range(1000)]
        assert len(s._heap) < 1150

    # Outdated heap entries, see issue #10757.

    def test_readd_resets_expiry(self):
        s = LimitedSet(expires=10)
        for i in range(100):
            s.add(i, now=i * 0.01)
        # The outdated heap entry for 0 must not expire the re-added item.
        s.add(0, now=100)
        s.purge(now=50)
        assert list(s) == [0]

    def test_readd_is_not_evicted_as_oldest(self):
        s = LimitedSet(maxlen=100)
        for i in range(100):
            s.add(i, now=i)
        s.add(0, now=1000)
        s.add(100, now=1001)
        assert 0 in s
        assert 1 not in s

    def test_pop_skips_outdated_entry_of_readded_item(self):
        s = LimitedSet()
        for i in range(100):
            s.add(i, now=i)
        s.add(0, now=1000)
        assert s.pop() == 1
        assert list(s)[-1] == 0

    def test_discard_does_not_expire_next_item(self):
        s = LimitedSet(expires=10)
        s.add('discarded', now=0)
        for i in range(100):
            s.add(i, now=100 + i)
        # Too few leftover entries for the heap to be rebuilt.
        s.discard('discarded')
        assert len(s._heap) == len(s) + 1
        # The entry left behind by discard() is old enough to expire, but
        # no item of the set is.
        s.purge(now=50)
        assert len(s) == 100
        assert 0 in s

    # Sequence numbers copied by update() from another LimitedSet.
    def test_add_after_update_from_limited_set(self):
        other = LimitedSet()
        other.add('x', now=5.0)
        s = LimitedSet()
        s.update(other)
        # Same insertion time as the copied entry.
        s.add(1, now=5.0)
        assert list(s) == ['x', 1]
        assert s.pop() == 'x'
        assert s.pop() == 1

    def test_update_from_limited_set_into_non_empty_set(self):
        other = LimitedSet()
        other.add('x', now=5.0)
        s = LimitedSet()
        s.add(1, now=5.0)
        s.update(other)
        assert list(s) == [1, 'x']

    def test_init_from_limited_set(self):
        other = LimitedSet()
        other.add('x', now=5.0)
        s = LimitedSet(data=other)
        s.add(1, now=5.0)
        assert list(s) == ['x', 1]

    def test_update_from_limited_set_keeps_its_order(self):
        other = LimitedSet()
        for i in range(3):
            other.add(f'item{i}', now=1.0)
        s = LimitedSet(maxlen=2)
        s.update(other)
        # Same insertion time: the item added first there is the oldest.
        assert list(s) == ['item1', 'item2']
        assert len(s._heap) == len(s)
        assert other.as_dict() == {f'item{i}': 1.0 for i in range(3)}


class test_AttributeDict:

    def test_getattr__setattr(self):
        x = AttributeDict({'foo': 'bar'})
        assert x['foo'] == 'bar'
        with pytest.raises(AttributeError):
            x.bar
        x.bar = 'foo'
        assert x['bar'] == 'foo'


class test_Messagebuffer:

    def assert_size_and_first(self, buf, size, expected_first_item):
        assert len(buf) == size
        assert buf.take() == expected_first_item

    def test_append_limited(self):
        b = Messagebuffer(10)
        for i in range(20):
            b.put(i)
        self.assert_size_and_first(b, 10, 10)

    def test_append_unlimited(self):
        b = Messagebuffer(None)
        for i in range(20):
            b.put(i)
        self.assert_size_and_first(b, 20, 0)

    def test_extend_limited(self):
        b = Messagebuffer(10)
        b.extend(list(range(20)))
        self.assert_size_and_first(b, 10, 10)

    def test_extend_unlimited(self):
        b = Messagebuffer(None)
        b.extend(list(range(20)))
        self.assert_size_and_first(b, 20, 0)

    def test_extend_eviction_time_limited(self):
        b = Messagebuffer(3000)
        b.extend(range(10000))
        assert len(b) > 3000
        b.evict()
        assert len(b) == 3000

    def test_pop_empty_with_default(self):
        b = Messagebuffer(10)
        sentinel = object()
        assert b.take(sentinel) is sentinel

    def test_pop_empty_no_default(self):
        b = Messagebuffer(10)
        with pytest.raises(b.Empty):
            b.take()

    def test_repr(self):
        assert repr(Messagebuffer(10, [1, 2, 3]))

    def test_iter(self):
        b = Messagebuffer(10, list(range(10)))
        assert len(b) == 10
        for i, item in enumerate(b):
            assert item == i
        assert len(b) == 0

    def test_contains(self):
        b = Messagebuffer(10, list(range(10)))
        assert 5 in b

    def test_reversed(self):
        assert (list(reversed(Messagebuffer(10, list(range(10))))) ==
                list(reversed(range(10))))

    def test_getitem(self):
        b = Messagebuffer(10, list(range(10)))
        for i in range(10):
            assert b[i] == i


class test_BufferMap:

    def test_append_limited(self):
        b = BufferMap(10)
        for i in range(20):
            b.put(i, i)
        self.assert_size_and_first(b, 10, 10)

    def assert_size_and_first(self, buf, size, expected_first_item):
        assert buf.total == size
        assert buf._LRUpop() == expected_first_item

    def test_append_unlimited(self):
        b = BufferMap(None)
        for i in range(20):
            b.put(i, i)
        self.assert_size_and_first(b, 20, 0)

    def test_extend_limited(self):
        b = BufferMap(10)
        b.extend(1, list(range(20)))
        self.assert_size_and_first(b, 10, 10)

    def test_extend_unlimited(self):
        b = BufferMap(None)
        b.extend(1, list(range(20)))
        self.assert_size_and_first(b, 20, 0)

    def test_bufmaxsize_parameter_is_honored(self):
        b = BufferMap(None, bufmaxsize=3)
        b.extend(1, list(range(10)))
        self.assert_size_and_first(b, 3, 7)

    def test_total_tracks_bufmaxsize_eviction(self):
        b = BufferMap(None, bufmaxsize=3)
        for i in range(5):
            b.put(1, i)
        self.assert_size_and_first(b, 3, 2)

    def test_init_from_iterable(self):
        b = BufferMap(None, {'a': [1, 2, 3], 'b': [4, 5]})
        self.assert_size_and_first(b, 5, 1)

    def test_init_from_iterable_wraps_values_in_buffers(self):
        b = BufferMap(None, {'a': [1, 2, 3]})
        assert isinstance(b['a'], Messagebuffer)
        assert b.take('a') == 1

    def test_init_from_iterable_enforces_maxsize(self):
        b = BufferMap(4, {'a': list(range(50))})
        self.assert_size_and_first(b, 4, 46)

    def test_init_from_iterable_enforces_maxsize_beyond_evict_limit(self):
        # _evict() removes at most 100 items per call, so seeding more than
        # 100 items over maxsize must rely on the unlimited evict() to keep
        # the constructor's guarantee.
        b = BufferMap(4, {'a': list(range(1000))})
        self.assert_size_and_first(b, 4, 996)

    def test_high_volume_single_key_keeps_total_and_other_keys(self):
        # Regression for the total accounting fixed in #10705: on main, 1500
        # puts to one key pushed `total` to 1500 while the buffer held 1000,
        # evicting other keys' pending messages early.
        b = BufferMap(8192, bufmaxsize=1000)
        for i in range(1500):
            b.put('test-busy-key', i)
        b.put('test-other-key', 'keep')
        assert b.total == 1001
        assert len(b['test-busy-key']) == 1000
        assert b.take('test-other-key') == 'keep'

    def test_pop_empty_with_default(self):
        b = BufferMap(10)
        sentinel = object()
        assert b.take(1, sentinel) is sentinel

    def test_pop_empty_no_default(self):
        b = BufferMap(10)
        with pytest.raises(b.Empty):
            b.take(1)

    def test_repr(self):
        assert repr(Messagebuffer(10, [1, 2, 3]))

    def test_clear_resets_total(self):
        b = BufferMap(10)
        b.put('k1', 1)
        b.put('k2', 2)
        assert b.total == 2
        b.clear()
        assert b.total == 0
        assert len(b) == 0

    def test_pop_updates_total_and_handles_missing(self):
        b = BufferMap(10)
        b.extend('a', [1, 2, 3])
        b.put('b', 4)
        assert b.total == 4

        held = []
        original_pop = OrderedDict.pop

        def wrapped_pop(target, key, *default):
            if target is b:
                def probe():
                    acquired = b.mutex.acquire(blocking=False)
                    held.append(not acquired)
                    if acquired:
                        b.mutex.release()

                th = threading.Thread(target=probe)
                th.start()
                th.join()
            return original_pop(target, key, *default)

        with patch.object(OrderedDict, 'pop', wrapped_pop):
            popped = b.pop('a')
        assert list(popped) == [1, 2, 3]
        assert held == [True]
        assert b.total == 1

        sentinel = object()
        assert b.pop('missing', sentinel) is sentinel
        assert b.total == 1

        with pytest.raises(KeyError):
            b.pop('missing')
        assert b.total == 1

    def test_pop_to_evict_exhausts_limit_on_empty_buffers(self):
        b = BufferMap(None)
        for i in range(100):
            b.put(f'e{i}', 1)
            assert b.take(f'e{i}') == 1
        assert len(b) == 100

        b._pop_to_evict()

        assert len(b) == 0
        assert b.total == 0

    def test_context_manager_locks_mutex(self):
        b = BufferMap(10)

        def can_acquire():
            result = []

            def probe():
                acquired = b.mutex.acquire(blocking=False)
                result.append(acquired)
                if acquired:
                    b.mutex.release()

            th = threading.Thread(target=probe)
            th.start()
            th.join()
            return result[0]

        with b as ctx:
            assert ctx is b
            assert can_acquire() is False
            b.put('k1', 1)
            assert b.total == 1
        assert can_acquire() is True

    def test_evict_holds_mutex(self):
        b = BufferMap(None, {'a': [1, 2, 3, 4]})
        b.maxsize = 2
        held = []
        original_pop_to_evict = b._pop_to_evict

        def wrapped_pop_to_evict():
            def probe():
                acquired = b.mutex.acquire(blocking=False)
                held.append(not acquired)
                if acquired:
                    b.mutex.release()

            th = threading.Thread(target=probe)
            th.start()
            th.join()
            return original_pop_to_evict()

        b._pop_to_evict = wrapped_pop_to_evict
        b.evict()
        assert held == [True, True]
        assert b.total == 2

    def test_pop_to_evict_skips_empty_buffers(self):
        b = BufferMap(None)
        b.put('empty', 1)
        assert b.take('empty') == 1
        b.put('full', 2)
        b.put('full', 3)
        b.move_to_end('empty', last=False)

        b._pop_to_evict()

        assert 'empty' not in b
        assert b.total == 1
        assert list(b['full']) == [3]

    def test_concurrent_puts_preserve_total(self):
        b = BufferMap(maxsize=100000, bufmaxsize=100000)
        barrier = threading.Barrier(4)
        prev_interval = sys.getswitchinterval()

        def worker(key):
            barrier.wait()
            for i in range(1000):
                b.put(key, i)

        threads = [
            threading.Thread(target=worker, args=(f'k{i % 2}',))
            for i in range(4)
        ]
        sys.setswitchinterval(1e-6)
        try:
            for th in threads:
                th.start()
            for th in threads:
                th.join()
        finally:
            sys.setswitchinterval(prev_interval)

        true_count = sum(len(buf) for buf in b.values())
        assert b.total == true_count == 4000

    def test_concurrent_puts_and_takes_preserve_total(self):
        b = BufferMap(maxsize=20, bufmaxsize=50)
        barrier = threading.Barrier(4)
        prev_interval = sys.getswitchinterval()

        def producer(key):
            barrier.wait()
            for i in range(500):
                b.put(key, i)

        def consumer(key):
            barrier.wait()
            for _ in range(500):
                try:
                    b.take(key)
                except b.Empty:
                    pass

        threads = [
            threading.Thread(target=producer, args=('a',)),
            threading.Thread(target=producer, args=('b',)),
            threading.Thread(target=consumer, args=('a',)),
            threading.Thread(target=consumer, args=('b',)),
        ]
        sys.setswitchinterval(1e-6)
        try:
            for th in threads:
                th.start()
            for th in threads:
                th.join()
        finally:
            sys.setswitchinterval(prev_interval)

        true_count = sum(len(buf) for buf in b.values())
        assert b.total == true_count
        assert b.total <= b.maxsize


class test_ChainMap:

    def test_observers_not_shared(self):
        a = ChainMap()
        b = ChainMap()
        callback = Mock()
        a.bind_to(callback)
        b.update(x=1)
        callback.assert_not_called()
        a.update(x=1)
        callback.assert_called_once_with(x=1)

    @pytest.mark.parametrize('updates', [
        pytest.param({'foo': 1, 'bar': 2}, id='mapping'),
        pytest.param([('foo', 1), ('bar', 2)], id='list-of-pairs'),
        pytest.param((('foo', 1), ('bar', 2)), id='tuple-of-pairs'),
        pytest.param(
            (item for item in [('foo', 1), ('bar', 2)]),
            id='generator-of-pairs',
        ),
    ])
    def test_update_with_positional_argument_notifies_observer(self, updates):
        a = ChainMap()
        observed = {}
        a.bind_to(observed.update)

        a.update(updates)
        assert a.changes == observed == {'foo': 1, 'bar': 2}

    def test_pop_applies_key_t(self):
        cm = ChainMap(key_t=lambda key: key + '!')
        cm['foo'] = 1
        assert cm.pop('foo') == 1
        assert 'foo' not in cm

    def test_get_applies_key_t_once(self):
        cm = ChainMap(key_t=lambda key: key + '!')
        cm['foo'] = 1
        assert cm.get('foo') == 1
        assert cm.get('missing', 'fallback') == 'fallback'

    def test_setdefault_applies_key_t_once(self):
        cm = ChainMap(key_t=lambda key: key + '!')
        cm.setdefault('foo', 1)
        assert cm.changes == {'foo!': 1}
        cm.setdefault('foo', 2)
        assert cm.changes == {'foo!': 1}

    def test_getitem_respects_map_order(self):
        cm = ChainMap({'foo': 1}, {'foo': 2, 'bar': 3})
        assert cm['foo'] == 1
        assert cm['bar'] == 3
