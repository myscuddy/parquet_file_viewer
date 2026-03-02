#!/usr/bin/env python3
"""
Viewer GUI for browsing Dataset versions and subsets stored in Iceberg.

Usage (run with spark-submit and Iceberg packages):
  spark-submit --packages org.apache.iceberg:iceberg-spark-runtime-3.3_2.12:1.2.0 \
    src/viewer.py --config config.json

The GUI will prompt for a dataset name, show available versions, then subsets, and finally display the selected subset.
"""
import argparse
import json
import tkinter as tk
from tkinter import simpledialog, messagebox, ttk
from pyspark.sql import SparkSession


def build_spark(cfg):
    catalog = cfg.get("catalog", "iceberg_catalog")
    warehouse = cfg.get("warehouse", ".")
    catalog_type = cfg.get("catalog_type", "hadoop")

    spark = SparkSession.builder.appName("dataset_viewer") # type: ignore
    spark = spark.config(f"spark.sql.catalog.{catalog}", "org.apache.iceberg.spark.SparkCatalog") \
        .config(f"spark.sql.catalog.{catalog}.catalog-type", catalog_type) \
        .config(f"spark.sql.catalog.{catalog}.warehouse", warehouse) \
        .getOrCreate()

    return spark


class DatasetViewer:
    def __init__(self, spark, cfg):
        self.spark = spark
        self.catalog = cfg.get("catalog", "iceberg_catalog")
        self.db = cfg.get("db", "default")

        self.root = tk.Tk()
        self.root.title("Parquet Dataset Viewer")
        self.frame = ttk.Frame(self.root, padding=12)
        self.frame.grid()

        self.entry_btn = ttk.Button(self.frame, text="Open Dataset", command=self.open_dataset_prompt)
        self.entry_btn.grid(row=0, column=0)

        self.quit_btn = ttk.Button(self.frame, text="Quit", command=self.root.quit)
        self.quit_btn.grid(row=0, column=1)

    def open_dataset_prompt(self):
        ds = simpledialog.askstring("Dataset", "Enter Dataset name:", parent=self.root)
        if not ds:
            return
        self.dataset = ds
        registry = f"{self.catalog}.{self.db}.dataset_registry"
        try:
            rows = self.spark.sql(f"SELECT version, version_date, subsets FROM {registry} WHERE dataset_name = '{ds}' ORDER BY version DESC").collect()
        except Exception as e:
            messagebox.showerror("Error", f"Failed to read registry: {e}")
            return

        if not rows:
            messagebox.showinfo("No data", f"No versions found for dataset '{ds}'")
            return

        options = [(r.version, r.version_date) for r in rows]
        sel = self.popup_select_version(options)
        if sel is None:
            return
        selected_version = sel[0]
        # find matching row
        row = next((r for r in rows if r.version == selected_version), None)
        if not row:
            messagebox.showerror("Error", "Selected version not found")
            return

        subsets = row.subsets
        subset_options = [(i + 1, s["name"]) for i, s in enumerate(subsets)]
        subsel = self.popup_select_subset(subset_options)
        if subsel is None:
            return
        subset_idx = subsel[0] - 1
        subset_meta = subsets[subset_idx]
        table = subset_meta.get("table")
        self.show_table(table)

    def popup_select_version(self, options):
        win = tk.Toplevel(self.root)
        win.title("Select Version")
        lb = tk.Listbox(win, height=8, width=40)
        for v, d in options:
            lb.insert(tk.END, f"v{v}  {d}")
        lb.grid(row=0, column=0, columnspan=2)

        result = {}

        def on_select():
            idx = lb.curselection()
            if not idx:
                return
            sel = options[idx[0]]
            result["sel"] = sel
            win.destroy()

        def on_cancel():
            win.destroy()

        ttk.Button(win, text="Select", command=on_select).grid(row=1, column=0)
        ttk.Button(win, text="Cancel", command=on_cancel).grid(row=1, column=1)
        win.transient(self.root)
        win.grab_set()
        self.root.wait_window(win)
        return result.get("sel")

    def popup_select_subset(self, options):
        win = tk.Toplevel(self.root)
        win.title("Select Subset")
        lb = tk.Listbox(win, height=8, width=60)
        for i, n in options:
            lb.insert(tk.END, f"{i}: {n}")
        lb.grid(row=0, column=0, columnspan=2)

        result = {}

        def on_select():
            idx = lb.curselection()
            if not idx:
                return
            sel = options[idx[0]]
            result["sel"] = sel
            win.destroy()

        def on_cancel():
            win.destroy()

        ttk.Button(win, text="Select", command=on_select).grid(row=1, column=0)
        ttk.Button(win, text="Cancel", command=on_cancel).grid(row=1, column=1)
        win.transient(self.root)
        win.grab_set()
        self.root.wait_window(win)
        return result.get("sel")

    def show_table(self, table_name):
        try:
            df = self.spark.table(table_name)
        except Exception as e:
            messagebox.showerror("Error", f"Failed to load table {table_name}: {e}")
            return

        rows = df.limit(500).collect()
        cols = df.columns

        win = tk.Toplevel(self.root)
        win.title(table_name)
        tv = ttk.Treeview(win, columns=cols, show="headings")
        for c in cols:
            tv.heading(c, text=c)
            tv.column(c, width=120)
        tv.grid(row=0, column=0, sticky="nsew")

        for r in rows:
            tv.insert("", tk.END, values=[str(getattr(r, c)) for c in cols])

        btn = ttk.Button(win, text="Close", command=win.destroy)
        btn.grid(row=1, column=0)

    def run(self):
        self.root.mainloop()


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--config", required=True, help="Path to JSON config with catalog settings")
    args = p.parse_args()

    with open(args.config, "r") as f:
        cfg = json.load(f)

    spark = build_spark(cfg)
    app = DatasetViewer(spark, cfg)
    app.run()
    spark.stop()


if __name__ == "__main__":
    main()
