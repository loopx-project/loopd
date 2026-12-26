"""Reusable randomized PBT runner with Zeller's ddmin & structural shrinking."""
from __future__ import annotations

import json
import os
import random
from collections.abc import Callable, Iterable, Sequence
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

T = TypeVar("T")


def resolve_seed(explicit: int | None = None) -> int:
    if explicit is not None:
        return explicit & 0xFFFFFFFF
    raw = os.environ.get("PBT_SEED", "").strip()
    if raw and (raw.isdigit() or (raw.startswith("-") and raw[1:].isdigit())):
        return int(raw) & 0xFFFFFFFF
    return int.from_bytes(os.urandom(4), "big")


def resolve_trials(base: int) -> int:
    raw = os.environ.get("PBT_TRIALS", "").strip()
    return int(raw) if raw.isdigit() and int(raw) > 0 else base


@dataclass(frozen=True)
class Gen(Generic[T]):
    sample: Callable[[random.Random], T]
    shrink: Callable[[T], Iterable[T]] | None = None


def list_gen(elem: Gen[T], min_len: int, max_len: int) -> Gen[list[T]]:
    def _sample(rng: random.Random) -> list[T]:
        return [elem.sample(rng) for _ in range(rng.randint(min_len, max_len))]

    def _shrink(items: list[T]) -> Iterable[list[T]]:
        if len(items) > min_len:
            yield items[:min_len]
            mid = max(min_len, len(items) // 2)
            if mid < len(items):
                yield items[:mid]
                yield items[-mid:]
            for i in range(len(items)):
                yield items[:i] + items[i + 1 :]
        if elem.shrink is not None:
            for i, item in enumerate(items):
                for smaller in elem.shrink(item):
                    yield [*items[:i], smaller, *items[i + 1 :]]

    return Gen(sample=_sample, shrink=_shrink)


def _size(v: Any) -> int:
    return len(v) if isinstance(v, (list, tuple, str, bytes, dict)) else 1


def ddmin_sequence(
    seq: Sequence[T], fails: Callable[[list[T]], BaseException | None], *, max_steps: int = 120,
) -> tuple[list[T], BaseException | None, int]:
    """Zeller's ddmin delta debugging to shrink failing command/event traces."""
    cur, last_err, steps, n = list(seq), None, 0, 2
    while len(cur) >= 2 and steps < max_steps:
        chunk_sz, reduced = (len(cur) + n - 1) // n, False
        for mode in (0, 1):
            for i in range(0, len(cur), chunk_sz):
                if steps >= max_steps:
                    break
                cand = cur[i : i + chunk_sz] if mode == 0 else cur[:i] + cur[i + chunk_sz :]
                if not cand or len(cand) == len(cur):
                    continue
                steps += 1
                err = fails(cand)
                if err is not None:
                    cur, last_err, n, reduced = cand, err, (2 if mode == 0 else max(n - 1, 2)), True
                    break
            if reduced:
                break
        if not reduced:
            if n >= len(cur):
                break
            n = min(len(cur), n * 2)
    return cur, last_err, steps


def for_all(
    name: str, generator: Gen[T], prop: Callable[[T], None], *,
    trials: int = 60, seed: int | None = None, max_shrink_steps: int = 120, is_sequence: bool = True,
) -> tuple[int, int]:
    """Run genuinely randomized trials with automatic shrinking and reproducible seed reporting."""
    resolved_seed, resolved_trials = resolve_seed(seed), resolve_trials(trials)
    rng = random.Random(resolved_seed)

    def _run(cand: Any) -> BaseException | None:
        try:
            prop(cand)
            return None
        except BaseException as exc:
            if isinstance(exc, KeyboardInterrupt):
                raise
            return exc

    for trial in range(1, resolved_trials + 1):
        sample = generator.sample(rng)
        err = _run(sample)
        if err is None:
            continue
        best, best_err, steps, orig_sz = sample, err, 0, _size(sample)
        if is_sequence and isinstance(best, list):
            best, dd_err, dd_steps = ddmin_sequence(best, _run, max_steps=max_shrink_steps)
            if dd_err is not None:
                best_err = dd_err
            steps += dd_steps
        if generator.shrink is not None:
            improved = True
            while improved and steps < max_shrink_steps:
                improved = False
                for cand in generator.shrink(best):
                    if steps >= max_shrink_steps:
                        break
                    steps += 1
                    cand_err = _run(cand)
                    if cand_err is not None:
                        best, best_err, improved = cand, cand_err, True
                        break
        rendered = json.dumps(best, ensure_ascii=False, default=str)
        raise AssertionError(
            f"[PBT FAIL] {name} | PBT_SEED={resolved_seed} trial={trial}/{resolved_trials} "
            f"shrunk={orig_sz}->{_size(best)} ({steps} steps)\n"
            f"counterexample={rendered}\ncause={type(best_err).__name__}: {best_err}"
        ) from best_err
    return resolved_seed, resolved_trials
