"""Estágio ml: machine learning (scikit-learn).

Treina e avalia um DecisionTreeClassifier sobre features dos eventos/produtos,
reportando acurácia no conjunto de teste.
"""

import argparse
import json

import pandas as pd
from sklearn.model_selection import train_test_split
from sklearn.tree import DecisionTreeClassifier
from sklearn.metrics import accuracy_score


def main(input_path: str, output_path: str) -> int:
    """Executa o estágio ml. Retorna 0 em sucesso, != 0 em falha."""
    try:
        df = pd.read_parquet(input_path)

        X = df[["price", "price_ratio", "user_bucket"]]
        y = df["converteu"]

        X_train, X_test, y_train, y_test = train_test_split(
            X, y, test_size=0.3, random_state=42, shuffle=True
        )

        clf = DecisionTreeClassifier(random_state=42)
        clf.fit(X_train, y_train)

        y_pred = clf.predict(X_test)
        accuracy = round(accuracy_score(y_test, y_pred), 4)

        result = {"accuracy": accuracy}
        with open(output_path, "w", encoding="utf-8") as f:
            f.write(json.dumps(result, sort_keys=True))

        return 0
    except Exception as e:
        print(f"Erro no estágio ml: {e}")
        return 1


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Estágio ML: treina DecisionTree e grava métricas.")
    parser.add_argument("--input", required=True, help="Caminho para features.parquet")
    parser.add_argument("--output", required=True, help="Caminho para ml_metrics.json")
    args = parser.parse_args()

    exit(main(args.input, args.output))
