import pandas as pd
import numpy as np
import pydoc
from tabulate import tabulate
import matplotlib.pyplot as plt
import argparse
import os
import sys
import re
import ast

SPLIT_VALS     = ["train","val","train_val","test"]
TARGET_VALS    = ["benign", "malicious", "all"]
SELECTION_VALS = ["random", "burst", "degree","betweenness", "event_type", "rarity"]
EDGE_RULE_VALS = ["src_node", "dst_node","both_nodes", "either_node"]
FRACTIONS_VALS = ["0.1", "0.3", "0.5", "0.7", "0.9"]

LOG_FOLDER = "./perturbation_tests/logs"

# Metric that are obtained from log files 
RESULT_DICT = {
    "run_args" : [],
    "nodes_total" : [],
    "nodes_malicious" : [],
    "nodes_benign" : [],
    "malicious_detected" : [],
    "malicious_undetected" : [],
    "tp" : [],
    "fp" : [],
    "tn" : [],
    "fn" : [],
    "precision" : [],
    "recall": [],
    "fpr" : [],
    "fscore" : [],
    "ap" : [],
    "accuracy" : [],
    "balanced_acc" : [],
    # "auc" : [],
    # "dor" : [],
    # "mcc" : [],

    # "ap" : [],
    # "ap" : [],
    # "fp_in_malicious_tw_ratio" : [],
    # "percent_detected_attacks" : [],
    # "fps_if_all_attacks_detected" : [],
    # "tps_if_all_attacks_detected" : [],
    # "precision_if_all_attacks_detected" : [],
    # "recall_if_all_attacks_detected" : [],
    "adp_score" : []
    # "threshold" : [],
    # "discrim_score_att_0" : [],
    # "discrim_score_att_1" : [],
    # "discrim_score_att_2" : [],
    # "discrimination" : [],
    # "discrim_tp_att_0" : [],
    # "discrim_tp_att_1" : [],
    # "discrim_tp_att_2" : [],
    # "discrim_tp_att_sum" : [],
    # "tp_att_0" : [],
    # "tp_att_1" : [],
    # "tp_att_2" : [],
    #"epoch" : [],

}



def check_logs(dataset: str, model: str) -> bool:
    """
    Check if there are any available runs, for the given
    model + dataset combination
    """
    path = f"{LOG_FOLDER}/{model}-{dataset}"    
    return os.path.exists(path) 



def clean_args(args):
    """
    Returns a dictionary with arguments that have 
    values (a.k.a are not None)
    """
    ans = {}
    for arg, v in vars(args).items():
        if v is not None:
            ans[arg] = v

    return ans


def filtrate_runs(args, runs: [str]) -> [str]:
    """
    Returns a list of runs that have the
    correct arguments. Check if first line 
    (wich list the perturbation keys and values)
    contains the values in args (it doesnt check key
    it only check values, so it is important that
    the values of each pertubation be diferent)
    """
    filtrated_runs = []
    exclude_keys = {'dataset', 'model'}
    filtrate_vals = [val for key, val in args.items() if key not in exclude_keys]

    for log_file in runs:
        skip = False
        with open(f"{LOG_FOLDER}/{args['model']}-{args['dataset']}/{log_file}") as f:
            # First line contains yyyy-mm-dd hh:mm:ss so 20: ignores those characters 
            first_line = f.readline()[20:]
            for filter in filtrate_vals:
                if filter not in first_line:
                    skip = True

            if not skip:
                filtrated_runs.append(log_file)

    #print(f"Filtrated {len(filtrated_runs)} from a total of {len(runs)}")
    #print(f"Filtrated using the following values  (not the keys):  {filtrate_vals} ")
    print(filtrate_vals)
    return filtrated_runs

def get_and_store_results(args, run : str):
    """
    Stores in RESULT_DICT the results of the best epoch, saved in the log files.
    This results were obtained agains the test set.
    """
    log_file_path = f"{LOG_FOLDER}/{args['model']}-{args['dataset']}/{run}"
    start_pattern = re.compile(r"Best epoch \((\d+)\) stats")
    stop_pattern = "Best scores file"
    collecting = False

    with open(log_file_path, 'r') as file:
        for line in file:

            if not collecting:
                match = start_pattern.search(line)
                if match:
                    collecting = True
                    continue  

            if collecting:
                # Check if this line is the stop condition
                if stop_pattern in line:
                    break
                # Process or save the line using your slice logic
                cleaned_line = line[21:].strip().split()
                key = cleaned_line[0].replace(":","")
                if key in RESULT_DICT:
                    val = cleaned_line[1]
                    RESULT_DICT[key].append(val)
                
def get_and_store_args(args, run : str):
    """
    Stores the arguments used in a run in RESULT_DICT
    """
    log_file_path = f"{LOG_FOLDER}/{args['model']}-{args['dataset']}/{run}"
    with open(log_file_path) as f:
        first_line = f.readline()[21:]
        RESULT_DICT["run_args"].append(first_line)


def pretty_print_metrics():
    RESULT_DICT.pop("run_args")
    df = pd.DataFrame.from_dict(RESULT_DICT, orient='index').T
    # Ensure everything is fully expanded (no truncation)
    # Convert the DataFrame into a gorgeous terminal grid table
    # tablefmt options: 'fancy_grid', 'grid', 'pipe', 'psql'
    table_string = tabulate(
        df, 
        headers='keys', 
        #tablefmt='fancy_grid', # For visualization
        tablefmt='tsv', # To copy and paste to excel directly 
        showindex=True,
        # maxcolwidths=[30] # Optional: limits very wide text like run_args to 30 chars wide per cell, or remove it to see everything fully expanded
    )

    # Open it in the terminal pager so you can scroll up, down, left, and right (press 'q' to exit)
    print(table_string + "\n")



def summarize_runs(args):
    """
    Summarizes all .logs from a given:
    - dataset + model combination
    - filters given in args
    """
    args = clean_args(args)
    #print(f"Filters (values) that are going to be applied : {args}")
    #print(args)

    runs = os.listdir(f"{LOG_FOLDER}/{args['model']}-{args['dataset']}")
    filtered_runs = filtrate_runs(args,runs)

    if len(filtered_runs) == 0:
        print(f"No available runs after aplying given values in filter \n")
        sys,exit(0)


    for run in filtered_runs:
        if ".log" in run:
            get_and_store_args(args,run)
            get_and_store_results(args, run)


def metrics_on_original_node_set(df):
    """
    Metrics evaluated on the node set of the unperturbed graph.
    Nodes removed by the perturbation cannot be flagged, so they count as
    negative predictions: removed malicious node -> FN, removed benign node -> TN.
    TP and FP are unchanged, so precision is unchanged and not recomputed.
    AP and ADP need per-node scores and are not recomputed here.
    Assumes df holds a single model + dataset combination.
    """
    df = df.copy()


    # Numeric copies of the counts (original columns are left as they are)
    tp = pd.to_numeric(df["tp"], errors="coerce")
    fp = pd.to_numeric(df["fp"], errors="coerce")
    tn = pd.to_numeric(df["tn"], errors="coerce")
    fn = pd.to_numeric(df["fn"], errors="coerce")

    bad = tp.isna() | fp.isna() | tn.isna() | fn.isna()
    if bad.any():
        raise ValueError(f"Non-numeric or missing counts in {bad.sum()} rows:\n"
                         f"{df.loc[bad, ['target', 'tp', 'fp', 'tn', 'fn']]}")

    # Class sizes of the original (unperturbed) graph, as scalars
    is_base = df["target"] == "none"
    P0 = (tp[is_base] + fn[is_base]).iloc[0]   # malicious nodes, original graph
    N0 = (tn[is_base] + fp[is_base]).iloc[0]   # benign nodes, original graph

    # Removed nodes (became isolated through the perturbation and were dropped)
    removed_mal = P0 - (tp + fn)
    removed_ben = N0 - (tn + fp)
    if (removed_mal < 0).any() or (removed_ben < 0).any():
        raise ValueError("A run has more nodes than the original graph; check the baseline rows.")

    # Removed nodes are negative predictions
    TN_ = tn + removed_ben   # benign, not flagged -> TN
    FN_ = fn + removed_mal   # malicious, not flagged -> FN (missed)

    df["_recall_"] = tp / (tp + FN_)            # denominator = P0
    df["_fpr_"] = fp / (fp + TN_)               # denominator = N0
    precision = pd.to_numeric(df["precision"], errors="coerce")
    if precision.isna().any():
        raise ValueError("Non-numeric or missing values in 'precision'.")

    denom = (precision + df["_recall_"]).replace(0, np.nan)
    df["_fscore_"] = (2 * precision  * df["_recall_"] / denom).fillna(0.0)
    df["_accuracy_"] = (tp + TN_) / (tp + TN_ + fp + FN_)
    df["_balanced_acc_"] = (df["_recall_"] + (1 - df["_fpr_"])) / 2


    return df
    
    


def build_runs_table(dataset: str, model: str, 
                     groupby_features : list[str], 
                     average_features : list[str],
                     count_features : list[str]) -> pd.DataFrame:
    """One row per run: run_args + metrics, plus model and dataset columns."""
    #print({k: len(v) for k, v in RESULT_DICT.items()})
    df = pd.DataFrame(RESULT_DICT)
    df['split']  = ""
    df['target'] = ""
    df['edge_rule'] = ""
    df['edge_types'] = ""
    df['fraction'] = ""
    df['selection'] = ""
    df['seed'] = ""
    df['model'] = model
    df['dataset'] = dataset

    # Iterate throuh each line df line and fill the values abobe with the values in run_args
    columns_to_fill = ['split','target','edge_rule','edge_types','fraction','selection','seed']

    for idx in df.index:
        run_args = ast.literal_eval(df.at[idx, "run_args"].strip())
        for c in columns_to_fill:
            df.at[idx, c] = run_args[c]
    df = df.drop(['run_args'], axis=1)
    # benign and all have no edge rule (None): give them a value, or groupby drops them
    df["edge_rule"] = df["edge_rule"].fillna("-")

    #pd.set_option('display.max_rows', None)
    #pd.set_option('display.max_columns', None)
    #pd.set_option('display.width', None)
    #pd.set_option('display.max_colwidth', None)
    df = metrics_on_original_node_set(df)
    print(df.columns)

    # Convert columns to int and float
    df[count_features] = df[count_features].astype(int)
    df[average_features] = df[average_features].astype(float)

    # Create groups and calculate mean/std results
    groups = df.groupby(groupby_features)

    #print(groups.size())
    # for name, group_df in groups:
    #     print(f"Group: {name}")
    #     print(group_df)

    # Calculate mean/std results
    stats = groups[average_features].agg(["mean","std"])
    stats.columns = [f"{metric}_{stat}" for metric, stat in stats.columns]
    stats["n_seeds"] = groups["seed"].count()

    # Calculate mean/std counts
    counts = groups[count_features].agg(["mean","std"])
    counts.columns = [f"{metric}_{stat}" for metric, stat in counts.columns]

    result_stats = stats.reset_index()
    result_counts = counts.reset_index()
    return result_stats, result_counts

def plot_metric(result, metric, title, out_path):
    fig, ax = plt.subplots(figsize=(6, 4))

    # The baseline (target "none", fraction 0): drawn separately, not as a series
    base_rows = result[result["target"] == "none"]
    base = base_rows[f"{metric}_mean"].iloc[0] if not base_rows.empty else None
    result = result[result["target"] != "none"]

    for (target, edge_rule), rows in result.groupby(["target", "edge_rule"]):
        rows = rows.sort_values("fraction")
        label = target if target != "malicious" else f"mal. {edge_rule}"
        x = list(rows["fraction"])
        mean = list(rows[f"{metric}_mean"])
        std = list(rows[f"{metric}_std"].fillna(0))

        if base is not None:  # every line starts from the baseline at f = 0
            x, mean, std = [0.0] + x, [base] + mean, [0.0] + std

        lower = [m - s for m, s in zip(mean, std)]
        upper = [m + s for m, s in zip(mean, std)]
        ax.plot(x, mean, marker="o", label=label)
        ax.fill_between(x, lower, upper, alpha=0.15)

    if base is not None:
        ax.axhline(base, color="gray", linestyle=":", label="unperturbed (f=0)")

    ax.set_title(title)
    ax.set_xlabel("edge-removal fraction f")
    ax.set_ylabel(metric)
    ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.18), ncol=3)
    fig.savefig(out_path, bbox_inches="tight")
    print(f"Saved fig in {out_path}")
    plt.close(fig)



def plot_all_metrics(result, metrics, title, out_path):
    fig, axes = plt.subplots(1, len(metrics), figsize=(4 * len(metrics), 3.5))

    # The baseline (target "none", fraction 0) is kept apart: it is not a series
    base_rows = result[result["target"] == "none"]
    series_rows = result[result["target"] != "none"]

    for ax, metric in zip(axes, metrics):
        # Baseline value of this metric (None if the baseline has not run yet)
        base = base_rows[f"{metric}_mean"].iloc[0] if not base_rows.empty else None

        for (target, edge_rule), rows in series_rows.groupby(["target", "edge_rule"]):
            rows = rows.sort_values("fraction")
            label = target if target != "malicious" else f"mal. {edge_rule}"
            x = list(rows["fraction"])
            mean = list(rows[f"{metric}_mean"])
            std = list(rows[f"{metric}_std"].fillna(0))

            if base is not None:  # every line starts from the baseline at f = 0
                x, mean, std = [0.0] + x, [base] + mean, [0.0] + std

            lower = [m - s for m, s in zip(mean, std)]
            upper = [m + s for m, s in zip(mean, std)]
            ax.plot(x, mean, marker="o", label=label)
            ax.fill_between(x, lower, upper, alpha=0.15)

        if base is not None:
            ax.axhline(base, color="gray", linestyle=":", label="unperturbed (f=0)")

        ax.set_title(metric)
        ax.set_xlabel("edge-removal fraction f")

    handles, labels = axes[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="upper center", bbox_to_anchor=(0.5, 1.12), ncol=len(labels))
    fig.suptitle(title, y=1.18)

    fig.savefig(out_path, bbox_inches="tight")
    print(f"Saved fig in {out_path}")
    plt.close(fig)

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset", type=str, required=True, help="Choose the dataset")
    parser.add_argument("--model", type=str, required=True, help="Choose the model")
    parser.add_argument("--split", type=str, choices=SPLIT_VALS, help="Choose the split that the perturbations were applied")   
    parser.add_argument("--target", type=str, choices=TARGET_VALS, help="Choose the edges that were lost")   
    parser.add_argument("--selection", type=str, choices=SELECTION_VALS, help="Choose edge selection strategy used")
    parser.add_argument("--edge_rule", type=str, choices=EDGE_RULE_VALS, help="Choose wich edges counted as malicious (target=malicious)")
    parser.add_argument("--edge_type", type=str, help="Choose wich edges types were pertubed, empty=all")
    parser.add_argument("--fraction", type=str, choices=FRACTIONS_VALS, help="Choose wich edges types were pertubed, empty=all")
    parser.add_argument("--seed", type=str,  help="Choose wich seed was used, empty=all")

    args = parser.parse_args()

    if not check_logs(args.dataset, args.model):
        print(f"No run found for the dataset {args.dataset} and model {args.model} ")
        sys.exit(0)
    

    summarize_runs(args)
    groupby_features = ['target', 'edge_rule', 'fraction'] # defines the features we use to group results (to later do the average and standard deviation)
    average_features = ['precision', 'recall', 'fpr', 'fscore', 'ap',
                     'accuracy', 'balanced_acc', 'adp_score',
                    '_recall_', '_fpr_', '_fscore_', '_accuracy_', '_balanced_acc_'] # defines wich features we want the average/std from
    count_features = ['nodes_total', 'nodes_malicious', 'nodes_benign',
                    'tp', 'fp', 'tn', 'fn']
    #test = [len(value) for value in RESULT_DICT.values()]
    #print(test)
    #print(RESULT_DICT)
    stats_metrics, stats_counts = build_runs_table(args.dataset, args.model, groupby_features, average_features, count_features)
    base_cols = {
        c: c.removesuffix("_mean").removesuffix("_std")
        for c in stats_metrics.columns
    }

    metrics_surviving_nodes = [ # evaluated only on the nodes left after the perturbation 
        c for c, base in base_cols.items()
        if not str(c).startswith("_") and base in average_features
    ]

    metrics_original_nodes = [  # evaluated on the node set of the unperturbed graph
        c for c, base in base_cols.items()
        if str(c).startswith("_") and base in average_features
    ]
    

    print(stats_metrics.columns)
    print(metrics_surviving_nodes)
    print(metrics_original_nodes)

    features_surviving_nodes = list(dict.fromkeys(c.removesuffix("_mean").removesuffix("_std") for c in metrics_surviving_nodes))
    features_original_nodes = list(dict.fromkeys(c.removesuffix("_mean").removesuffix("_std") for c in metrics_original_nodes))


    # Uncoment code bellow to make individual graph
    #for metric in columns_to_plot:
    #    plot_metric(stats, metric, f"{args.model} - {args.dataset} [{metric}]", f"perturbation_tests/img/{args.model}_{args.dataset}_{metric}.png")
    
    plot_all_metrics(stats_metrics[groupby_features + metrics_surviving_nodes],features_surviving_nodes, f"{args.model} - {args.dataset}",f"perturbation_tests/img/{args.model}_{args.dataset}_metrics_surviving_nodes.png")
    plot_all_metrics(stats_metrics[groupby_features + metrics_original_nodes],  features_original_nodes, f"{args.model} - {args.dataset}",f"perturbation_tests/img/{args.model}_{args.dataset}_metrics_original_nodes.png")
    plot_all_metrics(stats_counts, count_features, f"{args.model} - {args.dataset}",f"perturbation_tests/img/{args.model}_{args.dataset}_counts_all.png")

    #pretty_print_metrics()
    

    