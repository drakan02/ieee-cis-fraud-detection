"""Command-line entry point for the model-first workflow."""
import argparse
import json
from pathlib import Path

from p3.dataset import prepare, verify
from p3.protocol import split


def check_reference_recipe(args):
    if args.group == "model" and args.action in {"history-a", "search", "compare"}:
        baseline = json.loads((args.baseline / "baseline_report.json").read_text())["b2"]
        if not isinstance(baseline, dict):
            raise ValueError("No baseline selected for the fixed reference recipe.")
        if (baseline.get("arm"), baseline.get("family"), baseline.get("profile")) != ("snapshot-xgboost","xgboost","snapshot"):
            raise ValueError(f"Reference {args.action} requires snapshot-xgboost. "
                             f"Selected {baseline.get('arm')}. Preserve this baseline, skip the fixed reference step.")
    if args.group == "competition" and args.action == "predict":
        arm = json.loads((args.frozen/"report-lock.json").read_text())["selected_development_arm"]
        if arm != "blend-equal":
            raise ValueError(f"Fixed P0 comparison requires blend-equal, found {arm}. Keep the selected baseline.")


def main(argv=None):
    parser = argparse.ArgumentParser(prog="p3")
    scope = parser.add_subparsers(dest="group", required=True)
    commands = scope.add_parser("data", help="Verify, prepare and split IEEE-CIS data")
    data = commands.add_subparsers(dest="action", required=True)
    verify_command = data.add_parser("verify", help="Check acquisition hashes, schemas and IDs")
    verify_command.add_argument("--raw", type=Path, default=Path("data/raw/ieee_cis"))
    prepare_command = data.add_parser("prepare", help="Materialize the eligible P2 data")
    prepare_command.add_argument("--raw", type=Path, default=Path("data/raw/ieee_cis"))
    prepare_command.add_argument("--boundary", type=Path, default=Path("article/ranh-gioi-project-2.json"))
    prepare_command.add_argument("--out", type=Path, required=True)
    split_command = data.add_parser("split", help="Lock nested temporal P2 splits")
    split_command.add_argument("--prepared", type=Path, required=True)
    split_command.add_argument("--config", type=Path, default=Path("configs/protocol-causal.json"))
    split_command.add_argument("--out", type=Path, required=True)
    model_command = scope.add_parser("model", help="Train and evaluate P2 models")
    model = model_command.add_subparsers(dest="action", required=True)
    baseline = model.add_parser("baseline", help="Compare Core and Snapshot. Reference history/search/compare require snapshot-xgboost to win.")
    baseline.add_argument("--prepared", type=Path, required=True)
    baseline.add_argument("--split", type=Path, required=True)
    baseline.add_argument("--config", type=Path, default=Path("configs/baselines.json"))
    baseline.add_argument("--out", type=Path, required=True)
    history_a = model.add_parser("history-a", help="Compare History A with the locked B2 control")
    history_a.add_argument("--prepared", type=Path, required=True)
    history_a.add_argument("--split", type=Path, required=True)
    history_a.add_argument("--baseline", type=Path, required=True)
    history_a.add_argument("--out", type=Path, required=True)
    search = model.add_parser("search", help="Run a nested search for one tree family")
    search.add_argument("--prepared", type=Path, required=True)
    search.add_argument("--split", type=Path, required=True)
    search.add_argument("--baseline", type=Path, required=True)
    search.add_argument("--config", type=Path, default=Path("configs/search-p2.json"))
    search.add_argument("--family", choices=("xgboost", "lightgbm", "catboost"), required=True)
    search.add_argument("--out", type=Path, required=True)
    comparison = model.add_parser("compare", help="Compare tuned trees and temporal ensembles")
    comparison.add_argument("--prepared", type=Path, required=True)
    comparison.add_argument("--split", type=Path, required=True)
    comparison.add_argument("--baseline", type=Path, required=True)
    comparison.add_argument("--search-runs", type=Path, required=True)
    comparison.add_argument("--out", type=Path, required=True)
    lock = model.add_parser("freeze", help="Refit, calibrate and register the retrospective contrast")
    lock.add_argument("--prepared", type=Path, required=True)
    lock.add_argument("--split", type=Path, required=True)
    lock.add_argument("--selection", type=Path, required=True)
    lock.add_argument("--out", type=Path, required=True)
    evaluate = model.add_parser("evaluate-locked", help="Evaluate only the registered retrospective contrast")
    evaluate.add_argument("--prepared", type=Path, required=True)
    evaluate.add_argument("--split", type=Path, required=True)
    evaluate.add_argument("--frozen", type=Path, required=True)
    evaluate.add_argument("--out", type=Path, required=True)
    amount_route = model.add_parser("route-amount", help="Explore a low-amount guardrail on development OOF")
    amount_route.add_argument("--prepared", type=Path, required=True)
    amount_route.add_argument("--split", type=Path, required=True)
    amount_route.add_argument("--selection", type=Path, required=True)
    amount_route.add_argument("--frozen", type=Path, required=True)
    amount_route.add_argument("--out", type=Path, required=True)
    amount_route.add_argument("--preserve-reviews", action="store_true",
                              help="Require the same review IDs when tuning conservative score bands")
    competition = scope.add_parser("competition", help="Produce local official-test predictions")
    competition_actions = competition.add_subparsers(dest="action", required=True)
    compete = competition_actions.add_parser("predict", help="Export Kaggle CSVs from registered P2 bundles")
    compete.add_argument("--raw", type=Path, default=Path("data/raw/ieee_cis"))
    compete.add_argument("--frozen", type=Path, required=True)
    compete.add_argument("--router", type=Path, required=True)
    compete.add_argument("--out", type=Path, required=True)
    winner_features = competition_actions.add_parser("prepare-winner", help="Build P0-only batch UID features")
    winner_features.add_argument("--raw", type=Path, default=Path("data/raw/ieee_cis"))
    winner_features.add_argument("--config", type=Path, default=Path("configs/p0-winner-cpu.json"))
    winner_features.add_argument("--out", type=Path, required=True)
    winner_train = competition_actions.add_parser("train-winner", help="Validate and refit one P0 winner-inspired tree family")
    winner_train.add_argument("--features", type=Path, required=True)
    winner_train.add_argument("--family", choices=("lightgbm", "xgboost", "catboost"), required=True)
    winner_train.add_argument("--out", type=Path, required=True)
    winner_blend = competition_actions.add_parser("blend-winner", help="Select and export a P0 ensemble")
    winner_blend.add_argument("--features", type=Path, required=True)
    winner_blend.add_argument("--models", type=Path, required=True)
    winner_blend.add_argument("--out", type=Path, required=True)
    monthly = competition_actions.add_parser("monthly-xgb", help="Fit P0 XGBoost on five months and hold out one")
    monthly.add_argument("--features", type=Path, required=True)
    monthly.add_argument("--reference", type=Path, required=True)
    monthly.add_argument("--fold", type=int, choices=range(6), nargs="+", required=True)
    monthly.add_argument("--out", type=Path, required=True)
    numeric = competition_actions.add_parser("numeric-lgbm", help="Fit P0 LightGBM with UID sequence features")
    numeric.add_argument("--features", type=Path, required=True)
    numeric.add_argument("--uid-sources", type=Path, required=True)
    numeric.add_argument("--out", type=Path, required=True)
    uid_release = competition_actions.add_parser("published-uid-finalize", help="Select public UID postprocessing and export P0 candidates")
    uid_release.add_argument("--features", type=Path, required=True)
    uid_release.add_argument("--reference", type=Path, required=True)
    uid_release.add_argument("--finalist", type=Path, required=True)
    uid_release.add_argument("--uid-sources", type=Path, required=True)
    uid_release.add_argument("--numeric", type=Path, required=True)
    uid_release.add_argument("--monthly", type=Path, required=True)
    uid_release.add_argument("--out", type=Path, required=True)
    package = scope.add_parser("bundle", help="Verify a frozen tree bundle")
    bundle_commands = package.add_subparsers(dest="action", required=True)
    bundle_verify = bundle_commands.add_parser("verify", help="Verify hashes and replay the golden predictions")
    bundle_verify.add_argument("--bundle", type=Path, required=True)
    bundle_verify.add_argument("--lock", type=Path)
    args = parser.parse_args(argv)

    try:
        check_reference_recipe(args)
        if args.group == "bundle":
            from p3.bundle import verify_bundle

            bundle_type = json.loads((args.bundle / "bundle.json").read_text())["schema_version"]
            if bundle_type == "p3.capacity-bundle.v1":
                from p3.live_model import ROOT, SELECTION
                from p3.serving import CapacityHistoryScorer

                if args.lock is None:
                    selected = json.loads(SELECTION.read_text())
                    if args.bundle.resolve() != (ROOT / selected["bundle"]).resolve():
                        raise ValueError("Supply --lock for an alternate capacity bundle")
                    args.lock = ROOT / selected["lock"]
                result = CapacityHistoryScorer(args.bundle, args.lock).verification
            elif bundle_type == "p3.amount-router-bundle.v1":
                from p3.amount_router import verify_amount_bundle

                result = verify_amount_bundle(args.bundle)
            else:
                result = verify_bundle(args.bundle)
        elif args.group == "competition" and args.action == "predict":
            from p3.competition import run

            result = run(args.raw, args.frozen, args.router, args.out)
        elif args.group == "competition" and args.action == "prepare-winner":
            from p3.winner_features import prepare as prepare_winner

            result = prepare_winner(args.raw, args.config, args.out)
        elif args.group == "competition" and args.action == "train-winner":
            from p3.winner_train import train as train_winner

            result = train_winner(args.features, args.family, args.out)
        elif args.group == "competition" and args.action == "blend-winner":
            from p3.winner_blend import run as blend_winner

            result = blend_winner(args.features, args.models, args.out)
        elif args.group == "competition" and args.action == "monthly-xgb":
            from p3.monthly_winner import fit_folds

            result = fit_folds(args.features, args.reference, args.out, args.fold)
        elif args.group == "competition" and args.action == "numeric-lgbm":
            from p3.winner_numeric import train as train_numeric

            result = train_numeric(args.features, args.uid_sources, args.out)
        elif args.group == "competition" and args.action == "published-uid-finalize":
            from p3.published_uid import run as finalize_uid

            result = finalize_uid(args.features, args.reference, args.finalist, args.uid_sources,
                                  args.numeric, args.monthly, args.out)
        elif args.action == "verify":
            result = verify(args.raw)
            result.pop("headers")
        elif args.action == "prepare":
            boundary = json.loads(args.boundary.read_text())
            if not (args.boundary.parent / boundary["historical_split_manifest"]).is_file():
                raise ValueError("Thiếu manifest Project 2 trong article/project-history, SHA-256 "
                                 + boundary["historical_split_manifest_file_sha256"])
            result = prepare(args.raw, args.boundary, args.out)
        elif args.action == "split":
            result = split(args.prepared, args.config, args.out)
        elif args.action == "baseline":
            from p3.baseline import run

            result = run(args.prepared, args.split, args.config, args.out)
        elif args.action == "history-a":
            from p3.ablation import run

            result = run(args.prepared, args.split, args.baseline, args.out)
        elif args.action == "search":
            from p3.search import run

            result = run(args.prepared, args.split, args.baseline, args.config, args.family, args.out)
        elif args.action == "compare":
            from p3.selection import run

            result = run(args.prepared, args.split, args.baseline, args.search_runs, args.out)
        elif args.action == "freeze":
            from p3.finalize import freeze

            result = freeze(args.prepared, args.split, args.selection, args.out)
        elif args.action == "evaluate-locked":
            from p3.finalize import evaluate

            result = evaluate(args.prepared, args.split, args.frozen, args.out)
        elif args.action == "route-amount":
            from p3.amount_router import run

            result = run(args.prepared, args.split, args.selection, args.frozen, args.out,
                         preserve_reviews=args.preserve_reviews)
    except (OSError, ValueError, KeyError, AssertionError) as error:
        parser.exit(1, f"p3: {error}\n")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0
