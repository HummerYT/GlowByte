import pytest
from datetime import datetime
import pendulum

import sys
import os
sys.path.insert(0, os.path.abspath("/app/dags"))
from seasonal_model_dag import is_allowed_window

def test_is_allowed_window_spring_odd_hour():
    ts = pendulum.datetime(2026, 3, 15, 3, 0, tz="Europe/Moscow")
    assert is_allowed_window(ts) == True

def test_is_allowed_window_not_spring():
    ts = pendulum.datetime(2026, 1, 15, 3, 0, tz="Europe/Moscow")
    assert is_allowed_window(ts) == False

def test_is_allowed_window_even_hour():
    ts = pendulum.datetime(2026, 3, 15, 4, 0, tz="Europe/Moscow")
    assert is_allowed_window(ts) == False

def test_is_allowed_window_before_feb25():
    ts = pendulum.datetime(2026, 2, 24, 3, 0, tz="Europe/Moscow")
    assert is_allowed_window(ts) == False

def test_is_allowed_window_after_feb25():
    ts = pendulum.datetime(2026, 2, 26, 3, 0, tz="Europe/Moscow")
    assert is_allowed_window(ts) == False