import json
import networkx as nx
import pandas as pd

from pathlib import Path


def main():

    df = pd.read_csv(
        "data/reference/transaction_history.csv"
    )

    graph = nx.DiGraph()

    for row in df.itertuples():

        payer = row.payer_vpa
        payee = row.payee_vpa

        if graph.has_edge(payer, payee):

            graph[payer][payee]["amount"] += row.amount
            graph[payer][payee]["count"] += 1

        else:

            graph.add_edge(
                payer,
                payee,
                amount=row.amount,
                count=1
            )

    candidates = []

    for node in graph.nodes:

        unique_senders = graph.in_degree(node)

        incoming_amount = sum(
            data["amount"]
            for _, _, data in graph.in_edges(
                node, data=True
            )
        )

        if (
            unique_senders >= 10
            and incoming_amount >= 100000
        ):

            candidates.append({
                "account": node,
                "unique_senders": unique_senders,
                "incoming_amount": round(
                    incoming_amount, 2
                )
            })

    candidates.sort(
        key=lambda item: item["incoming_amount"],
        reverse=True
    )

    Path("data/gold").mkdir(
        parents=True, exist_ok=True
    )

    result = {
        "algorithm_version": "graph-v1",
        "nodes": graph.number_of_nodes(),
        "edges": graph.number_of_edges(),
        "candidate_count": len(candidates),
        "candidates": candidates
    }

    Path("data/gold/mule_candidates.json").write_text(
        json.dumps(result, indent=4)
    )

    print("Graph nodes:", graph.number_of_nodes())
    print("Graph edges:", graph.number_of_edges())
    print("Mule candidates:", len(candidates))


if __name__ == "__main__":
    main()
