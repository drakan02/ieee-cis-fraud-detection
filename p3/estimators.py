"""Fold-local preprocessing and fixed baseline recipes."""
import warnings

from catboost import CatBoostClassifier
from lightgbm import LGBMClassifier
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.exceptions import ConvergenceWarning
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import FunctionTransformer, OneHotEncoder, StandardScaler
from xgboost import XGBClassifier


TREE_FAMILIES = ("xgboost", "lightgbm", "catboost")
FAMILIES = ("logistic", *TREE_FAMILIES)


def _category_token(values):
    return ("v:" + values).fillna("m:").astype(object)


def _clip_scaled(values):
    return np.clip(values, -10, 10, out=values)


class FitEncoder:
    """Fit a fresh encoder on the estimator's training rows."""

    def __init__(self, family, categories, config):
        self.family = family
        self.categories = categories
        self.config = config

    def fit_transform(self, frame):
        if self.family == "logistic":
            numeric = [name for name in frame if name not in self.categories]
            self.logistic = ColumnTransformer(
                [
                    ("numeric", make_pipeline(
                        SimpleImputer(strategy="median", keep_empty_features=True),
                        StandardScaler(),
                        FunctionTransformer(_clip_scaled),
                    ), numeric),
                    ("category", OneHotEncoder(
                        handle_unknown="ignore", min_frequency=self.config["logistic"]["min_frequency"],
                        dtype=np.float32,
                    ), self.categories),
                ],
                sparse_threshold=1.0,
            )
            return self.logistic.fit_transform(self._token_frame(frame))

        if self.family in {"xgboost", "lightgbm"}:
            self.vocabulary = {
                name: pd.CategoricalDtype(pd.Index(frame[name].dropna().unique()).sort_values())
                for name in self.categories
            }
        return self.transform(frame)

    def _token_frame(self, frame):
        category_names = set(self.categories)
        return pd.DataFrame({
            name: _category_token(values) if name in category_names else values
            for name, values in frame.items()
        }, index=frame.index, copy=False)

    def transform(self, frame):
        if self.family == "logistic":
            return self.logistic.transform(self._token_frame(frame))
        if self.family == "catboost":
            return self._token_frame(frame)
        return pd.DataFrame({
            name: values.astype(self.vocabulary[name]) if name in self.vocabulary else values
            for name, values in frame.items()
        }, index=frame.index, copy=False)


def estimator(family, config, categories, rounds=None):
    seed, threads = config["seed"], config["threads"]
    params = dict(config[family])
    if family == "logistic":
        params.pop("min_frequency")
        return LogisticRegression(**params, solver="lbfgs", random_state=seed)
    if family == "xgboost":
        return XGBClassifier(
            **params, n_estimators=rounds, tree_method="hist", enable_categorical=True,
            random_state=seed, n_jobs=threads, device="cpu", verbosity=0,
        )
    if family == "lightgbm":
        return LGBMClassifier(
            **params, n_estimators=rounds, random_state=seed, n_jobs=threads,
            deterministic=True, force_col_wise=True, verbosity=-1,
        )
    if family == "catboost":
        return CatBoostClassifier(
            **params, iterations=rounds, thread_count=threads, random_seed=seed,
            cat_features=categories, loss_function="Logloss", has_time=True,
            task_type="CPU", allow_writing_files=False, verbose=False,
        )
    raise ValueError(f"unknown estimator: {family}")


def fit(model, matrix, labels):
    with warnings.catch_warnings(record=True) as recorded:
        warnings.simplefilter("always", ConvergenceWarning)
        model.fit(matrix, labels)
    return [str(warning.message) for warning in recorded]


def score(family, model, matrix, rounds=None):
    iteration = {}
    if rounds is not None:
        if family == "xgboost":
            iteration = {"iteration_range": (0, rounds)}
        elif family == "lightgbm":
            iteration = {"num_iteration": rounds}
        elif family == "catboost":
            iteration = {"ntree_end": rounds}
    if family == "catboost":
        iteration["thread_count"] = model.get_param("thread_count")
    return np.asarray(model.predict_proba(matrix, **iteration)[:, 1], dtype=np.float64)


def fitted_iterations(family, model):
    if family == "logistic":
        return int(model.n_iter_[0])
    if family == "xgboost":
        return model.get_booster().num_boosted_rounds()
    if family == "lightgbm":
        return model.booster_.current_iteration()
    return model.tree_count_
