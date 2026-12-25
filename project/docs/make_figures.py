"""Proje dokümantasyonu için şekiller (eğitimden sonra ana makinede çalıştırılır):

    python docs/make_figures.py

data/Telco-Customer-Churn.csv, models/metrics.json ve
models/test_scores_*.csv dosyalarını okur; PNG dosyalarını docs/figures/ klasörüne yazar.
"""
import json
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
FIG = os.path.join(ROOT, "docs", "figures")
os.makedirs(FIG, exist_ok=True)

INK, MUTED, GRID = "#1F2937", "#6B7280", "#E5E7EB"
STAY, CHURN = "#3B82F6", "#EF4444"
MODEL_COLORS = {"LogisticRegression": "#3B82F6", "RandomForest": "#10B981", "GBT": "#F59E0B"}

plt.rcParams.update({
    "font.family": "Arial", "font.size": 10, "axes.edgecolor": GRID, "axes.labelcolor": INK,
    "axes.titlesize": 11.5, "axes.titleweight": "bold", "axes.titlecolor": INK,
    "xtick.color": MUTED, "ytick.color": MUTED, "axes.grid": True, "grid.color": GRID,
    "grid.linewidth": 0.8, "axes.axisbelow": True, "axes.spines.top": False,
    "axes.spines.right": False, "legend.frameon": False, "figure.dpi": 100, "savefig.dpi": 200,
})


def save(fig, name):
    fig.tight_layout()
    fig.savefig(os.path.join(FIG, name), bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print("wrote", name)


def eda():
    df = pd.read_csv(os.path.join(ROOT, "data", "Telco-Customer-Churn.csv"))
    df["churn"] = (df["Churn"] == "Yes").astype(int)

    # 1) en güçlü üç kategorik etkene göre iptal oranı
    fig, axes = plt.subplots(1, 3, figsize=(11, 3.3), sharey=True)
    for ax, col in zip(axes, ["Contract", "InternetService", "PaymentMethod"]):
        rate = df.groupby(col)["churn"].mean().sort_values(ascending=False)
        labels = [s.replace(" (automatic)", "\n(automatic)").replace(" check", "\ncheck") for s in rate.index]
        bars = ax.bar(labels, rate.values, color=[CHURN if v > 0.3 else "#FCA5A5" for v in rate.values],
                      width=0.6)
        for b, v in zip(bars, rate.values):
            ax.text(b.get_x() + b.get_width() / 2, v + 0.01, f"{v:.0%}", ha="center", color=INK, fontsize=9)
        ax.set_title(f"Churn rate by {col}")
        ax.tick_params(axis="x", labelsize=8.5)
        ax.grid(axis="x", visible=False)
    axes[0].set_ylabel("share of customers who left")
    axes[0].yaxis.set_major_formatter(matplotlib.ticker.PercentFormatter(1.0))
    axes[0].axhline(df["churn"].mean(), color=MUTED, lw=1, ls="--")
    axes[0].text(2.4, df["churn"].mean() + 0.015, f"overall {df['churn'].mean():.1%}", color=MUTED,
                 fontsize=8, ha="right")
    save(fig, "eda_churn_by_category.png")

    # 2) sınıfa göre abonelik süresi ve aylık ücret
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.3))
    bins = np.arange(0, 75, 3)
    for label, color, name in ((0, STAY, "stayed"), (1, CHURN, "churned")):
        part = df[df["churn"] == label]
        axes[0].hist(part["tenure"], bins=bins, alpha=0.65, color=color, label=name, density=True)
        axes[1].hist(part["MonthlyCharges"], bins=np.arange(15, 125, 5), alpha=0.65, color=color,
                     label=name, density=True)
    axes[0].set_title("Tenure (months) by outcome"); axes[0].set_xlabel("tenure in months")
    axes[1].set_title("Monthly charges by outcome"); axes[1].set_xlabel("monthly charge (USD)")
    for ax in axes:
        ax.set_ylabel("density"); ax.legend()
    save(fig, "eda_numeric.png")

    # 3) sınıf dengesi ve veri ayrımı boyutları
    hist = pd.read_csv(os.path.join(ROOT, "data", "history.csv"))
    stream = pd.read_csv(os.path.join(ROOT, "data", "stream.csv"))
    fig, ax = plt.subplots(figsize=(5.4, 2.6))
    parts = [("full dataset", df["Churn"]), ("history (train+test)", hist["Churn"]),
             ("stream (Kafka)", stream["Churn"])]
    for i, (name, s) in enumerate(parts):
        yes = (s == "Yes").sum(); no = (s == "No").sum()
        ax.barh(i, no, color=STAY, height=0.55); ax.barh(i, yes, left=no, color=CHURN, height=0.55)
        ax.text(no + yes + 60, i, f"{len(s):,} rows  ({yes / len(s):.1%} churn)", va="center", fontsize=9,
                color=INK)
    ax.set_yticks(range(3), [p[0] for p in parts]); ax.invert_yaxis()
    ax.set_xlim(0, 10500); ax.set_xlabel("customers"); ax.grid(axis="y", visible=False)
    ax.set_title("Class balance and data split")
    ax.legend(handles=[matplotlib.patches.Patch(color=STAY, label="No churn"),
                       matplotlib.patches.Patch(color=CHURN, label="Churn")], loc="lower right")
    save(fig, "eda_split.png")


def model_figures():
    path = os.path.join(ROOT, "models", "metrics.json")
    if not os.path.exists(path):
        print("models/metrics.json missing - skipping model figures")
        return
    summary = json.load(open(path))
    models = summary["models"]

    # Test kümesinde ROC eğrileri
    fig, axes = plt.subplots(1, 2, figsize=(11, 3.8))
    for name in models:
        sc = pd.read_csv(os.path.join(ROOT, "models", f"test_scores_{name}.csv"))
        y, p = sc["label"].values, sc["probability"].values
        thr = np.r_[np.inf, np.sort(np.unique(p))[::-1]]
        tpr = [(p[y == 1] >= t).mean() for t in thr]
        fpr = [(p[y == 0] >= t).mean() for t in thr]
        axes[0].plot(fpr, tpr, color=MODEL_COLORS[name], lw=2,
                     label=f"{name} (AUC {models[name]['auc']:.3f})")
        prec = [((p >= t) & (y == 1)).sum() / max((p >= t).sum(), 1) for t in thr[1:]]
        axes[1].plot(tpr[1:], prec, color=MODEL_COLORS[name], lw=2,
                     label=f"{name} (AP {models[name]['pr_auc']:.3f})")
    axes[0].plot([0, 1], [0, 1], color=MUTED, ls="--", lw=1)
    axes[0].set(title="ROC curve (test set)", xlabel="false positive rate", ylabel="true positive rate")
    axes[1].set(title="Precision-recall curve (test set)", xlabel="recall", ylabel="precision", ylim=(0, 1.02))
    for ax in axes:
        ax.legend(loc="lower right" if ax is axes[0] else "upper right", fontsize=8.5)
    save(fig, "roc_pr.png")

    # metrik karşılaştırması
    keys = [("auc", "AUC-ROC"), ("accuracy", "Accuracy"), ("precision", "Precision"),
            ("recall", "Recall"), ("f1", "F1 (churn)")]
    fig, ax = plt.subplots(figsize=(11, 3.2))
    x = np.arange(len(keys)); w = 0.26
    for i, name in enumerate(models):
        vals = [models[name][k] for k, _ in keys]
        bars = ax.bar(x + (i - 1) * w, vals, w, color=MODEL_COLORS[name], label=name)
        for b, v in zip(bars, vals):
            ax.text(b.get_x() + b.get_width() / 2, v + 0.012, f"{v:.3f}", ha="center", fontsize=7.5, color=INK)
    ax.set_xticks(x, [k[1] for k in keys]); ax.set_ylim(0, 1.0); ax.grid(axis="x", visible=False)
    ax.set_title("Test-set metrics of the three tuned pipelines"); ax.legend(ncol=3, loc="upper right")
    save(fig, "model_comparison.png")

    # en iyi modelin en önemli özellikleri
    tf = summary["top_features"]
    names = [n.replace("_imp", "").replace("_ohe_", " = ") for n, _ in tf["values"]][:12][::-1]
    vals = [v for _, v in tf["values"]][:12][::-1]
    fig, ax = plt.subplots(figsize=(7.5, 4.0))
    colors = [CHURN if v > 0 else STAY for v in vals] if tf["kind"] == "coefficient" else "#10B981"
    ax.barh(names, vals, color=colors, height=0.6)
    ax.axvline(0, color=MUTED, lw=0.8)
    ax.set_title(f"Top features of the {summary['best_model']} model ({tf['kind']})")
    ax.tick_params(axis="y", labelsize=8.5); ax.grid(axis="y", visible=False)
    if tf["kind"] == "coefficient":
        ax.set_xlabel("standardised coefficient  (red = raises churn odds, blue = lowers)")
    save(fig, "top_features.png")


def gantt():
    """Gerçek zaman çizelgesi: proje başlangıcı 24 Ekim 2026, dokümantasyon bitişi 16 Kasım 2026."""
    import datetime as dt
    import matplotlib.dates as mdates

    d = lambda day, month: dt.date(2026, month, day)
    tasks = [  # (görev, ilk gün, son gün, tamamlandı)
        ("Choose scenario and dataset, explore data", d(24, 10), d(27, 10), True),
        ("Docker set-up, Kafka cluster (3 brokers, KRaft)", d(28, 10), d(31, 10), True),
        ("Kafka producer", d(31, 10), d(2, 11), True),
        ("Spark Structured Streaming consumer", d(3, 11), d(6, 11), True),
        ("Pre-processing and feature pipeline", d(4, 11), d(7, 11), True),
        ("Train, tune and evaluate the models", d(7, 11), d(9, 11), True),
        ("PostgreSQL sink + archive consumer", d(10, 11), d(11, 11), True),
        ("Grafana live dashboard", d(11, 11), d(13, 11), True),
        ("End-to-end integration, fault-tolerance tests", d(14, 11), d(16, 11), True),
        ("Documentation", d(13, 11), d(16, 11), True),
        ("Presentation in class and upload to SABIS", d(17, 11), d(30, 11), False),
    ]
    fig, ax = plt.subplots(figsize=(11, 4.4))
    for i, (name, s, e, done) in enumerate(tasks):
        start = mdates.date2num(s)
        length = (e - s).days + 1
        if done:
            ax.barh(i, length, left=start, height=0.55, color="#3B82F6")
        else:
            ax.barh(i, length, left=start, height=0.55, color="white", edgecolor="#3B82F6",
                    hatch="///", linewidth=1.2)
    today = mdates.date2num(d(16, 11)) + 1
    ax.axvline(today, color="#EF4444", lw=1.2, ls="--")
    ax.text(today + 0.3, 0.15, "16 Nov: system and\ndocumentation finished", color="#B91C1C",
            fontsize=8.5, va="center")
    ax.set_yticks(range(len(tasks)), [t[0] for t in tasks]); ax.invert_yaxis()
    ax.set_xlim(mdates.date2num(d(24, 10)) - 0.5, mdates.date2num(d(30, 11)) + 1.5)
    ax.xaxis.set_major_locator(mdates.WeekdayLocator(byweekday=mdates.MO))
    ax.xaxis.set_minor_locator(mdates.DayLocator())
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%d %b"))
    ax.grid(axis="y", visible=False)
    ax.set_title("Project timeline (Gantt chart), 24 October - 30 November 2026")
    ax.legend(handles=[matplotlib.patches.Patch(color="#3B82F6", label="done"),
                       matplotlib.patches.Patch(facecolor="white", edgecolor="#3B82F6", hatch="///",
                                                label="planned (last two weeks)")],
              loc="lower left", fontsize=8.5)
    save(fig, "gantt.png")


if __name__ == "__main__":
    eda()
    gantt()
    model_figures()
