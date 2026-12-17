"""Standardized Ridge regression with an unpenalized intercept."""
from dataclasses import dataclass
from math import isfinite

import numpy as np

TRAIN_SECONDS = 90*86400


@dataclass
class Ridge:
    center: np.ndarray
    scale: np.ndarray
    weights: np.ndarray
    intercept: float

    def predict(self, rows):
        return ((np.asarray(rows)-self.center)/self.scale) @ self.weights + self.intercept


def fit(samples, cutoff):
    data = [(x,y) for t,revealed,x,y in samples
            if cutoff-TRAIN_SECONDS <= t < revealed < cutoff]
    if not data:
        return None
    values, outcomes = zip(*data)
    x,y = np.asarray(values,dtype=float),np.asarray(outcomes,dtype=float)
    center = x.mean(axis=0)
    scale = x.std(axis=0)
    scale[scale == 0] = 1
    z = (x-center)/scale
    intercept = float(y.mean())
    weights = np.linalg.solve(z.T@z+np.eye(z.shape[1]),z.T@(y-intercept))
    return Ridge(center,scale,weights,intercept)


def allow_plan(forecast, cost):
    return forecast is not None and isfinite(forecast) and forecast > cost+.0005
