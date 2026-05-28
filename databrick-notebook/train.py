import os
import sys
import argparse
import importlib.util

import numpy as np
import pandas as pd
import evaluate

from datasets import Dataset, DatasetDict


def require_torch():
    print("Python executable:", sys.executable)
    print("Python version:", sys.version)

    if importlib.util.find_spec("torch") is None:
        raise RuntimeError(
            "PyTorch is not installed inside the SageMaker training container. "
            "Use a SageMaker PyTorch image correctly, or add torch to requirements.txt."
        )

    import torch
    print("torch found: True")
    print("torch version:", torch.__version__)
    print("cuda available:", torch.cuda.is_available())


def read_parquet_folder(path: str) -> pd.DataFrame:
    if not path:
        raise ValueError("Input channel path is missing.")

    files = []
    for root, _, filenames in os.walk(path):
        for filename in filenames:
            if filename.endswith(".parquet"):
                files.append(os.path.join(root, filename))

    if not files:
        raise ValueError(f"No parquet files found under {path}")

    print(f"Found {len(files)} parquet files under {path}")
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def build_text(df: pd.DataFrame) -> pd.DataFrame:
    required_cols = {"subject", "body_text", "label"}
    missing = required_cols - set(df.columns)

    if missing:
        raise ValueError(f"Missing required columns: {missing}")

    df = df.copy()
    df["subject"] = df["subject"].fillna("").astype(str)
    df["body_text"] = df["body_text"].fillna("").astype(str)
    df["label"] = df["label"].fillna("").astype(str)

    df["text"] = "[SUBJECT] " + df["subject"] + " [BODY] " + df["body_text"]
    df["target"] = df["label"].str.startswith("phishing_").astype("int64")

    return df[["text", "target"]]


accuracy_metric = evaluate.load("accuracy")
precision_metric = evaluate.load("precision")
recall_metric = evaluate.load("recall")
f1_metric = evaluate.load("f1")


def compute_metrics(eval_pred):
    logits, labels = eval_pred
    preds = np.argmax(logits, axis=-1)

    return {
        "accuracy": accuracy_metric.compute(
            predictions=preds,
            references=labels,
        )["accuracy"],
        "precision": precision_metric.compute(
            predictions=preds,
            references=labels,
            average="binary",
        )["precision"],
        "recall": recall_metric.compute(
            predictions=preds,
            references=labels,
            average="binary",
        )["recall"],
        "f1": f1_metric.compute(
            predictions=preds,
            references=labels,
            average="binary",
        )["f1"],
    }


def main():
    require_torch()

    from transformers import (
        AutoTokenizer,
        AutoModelForSequenceClassification,
        DataCollatorWithPadding,
        Trainer,
        TrainingArguments,
    )

    parser = argparse.ArgumentParser()

    parser.add_argument("--model_name", type=str, default="prajjwal1/bert-tiny")
    parser.add_argument("--max_length", type=int, default=128)
    parser.add_argument("--epochs", type=int, default=1)
    parser.add_argument("--train_batch_size", type=int, default=64)
    parser.add_argument("--eval_batch_size", type=int, default=64)
    parser.add_argument("--learning_rate", type=float, default=2e-5)
    parser.add_argument("--seed", type=int, default=42)

    parser.add_argument("--train_dir", type=str, default=os.environ.get("SM_CHANNEL_TRAIN"))
    parser.add_argument("--validation_dir", type=str, default=os.environ.get("SM_CHANNEL_VALIDATION"))
    parser.add_argument("--test_dir", type=str, default=os.environ.get("SM_CHANNEL_TEST"))
    parser.add_argument("--model_dir", type=str, default=os.environ.get("SM_MODEL_DIR", "/opt/ml/model"))

    args = parser.parse_args()

    print("Model name:", args.model_name)
    print("Train dir:", args.train_dir)
    print("Validation dir:", args.validation_dir)
    print("Test dir:", args.test_dir)
    print("Model dir:", args.model_dir)

    train_df = build_text(read_parquet_folder(args.train_dir))
    val_df = build_text(read_parquet_folder(args.validation_dir))
    test_df = build_text(read_parquet_folder(args.test_dir))

    print("Train rows:", len(train_df))
    print("Validation rows:", len(val_df))
    print("Test rows:", len(test_df))

    print("Train label counts:")
    print(train_df["target"].value_counts(dropna=False))

    print("Validation label counts:")
    print(val_df["target"].value_counts(dropna=False))

    print("Test label counts:")
    print(test_df["target"].value_counts(dropna=False))

    dataset = DatasetDict({
        "train": Dataset.from_pandas(train_df.reset_index(drop=True)),
        "validation": Dataset.from_pandas(val_df.reset_index(drop=True)),
        "test": Dataset.from_pandas(test_df.reset_index(drop=True)),
    })

    tokenizer = AutoTokenizer.from_pretrained(args.model_name)

    def tokenize_function(batch):
        return tokenizer(
            batch["text"],
            truncation=True,
            max_length=args.max_length,
        )

    tokenized_dataset = dataset.map(tokenize_function, batched=True)
    tokenized_dataset = tokenized_dataset.rename_column("target", "labels")
    tokenized_dataset = tokenized_dataset.remove_columns(["text"])

    tokenized_dataset.set_format(
        type="torch",
        columns=["input_ids", "attention_mask", "labels"],
    )

    data_collator = DataCollatorWithPadding(tokenizer=tokenizer)

    model = AutoModelForSequenceClassification.from_pretrained(
        args.model_name,
        num_labels=2,
    )

    training_args = TrainingArguments(
        output_dir="/tmp/bert_tiny_outputs",
        learning_rate=args.learning_rate,
        per_device_train_batch_size=args.train_batch_size,
        per_device_eval_batch_size=args.eval_batch_size,
        num_train_epochs=args.epochs,
        weight_decay=0.01,
        evaluation_strategy="epoch",
        save_strategy="epoch",
        logging_strategy="steps",
        logging_steps=50,
        load_best_model_at_end=True,
        metric_for_best_model="f1",
        greater_is_better=True,
        report_to=[],
        seed=args.seed,
    )

    trainer = Trainer(
        model=model,
        args=training_args,
        train_dataset=tokenized_dataset["train"],
        eval_dataset=tokenized_dataset["validation"],
        tokenizer=tokenizer,
        data_collator=data_collator,
        compute_metrics=compute_metrics,
    )

    trainer.train()

    validation_metrics = trainer.evaluate(tokenized_dataset["validation"])
    print("Validation metrics:", validation_metrics)

    test_metrics = trainer.evaluate(tokenized_dataset["test"])
    print("Test metrics:", test_metrics)

    os.makedirs(args.model_dir, exist_ok=True)

    model.save_pretrained(args.model_dir)
    tokenizer.save_pretrained(args.model_dir)

    print(f"Model saved to {args.model_dir}")


if __name__ == "__main__":
    main()