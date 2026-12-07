from glob import glob
from pathlib import Path

import matplotlib.pyplot as plt
import numpy as np

out_location = Path("chord_figs")
if not out_location.exists():
    out_location.mkdir()

# collect the input files for parsing the node ids
# NOTE: we expect these ids to be in hex format
file_prefix = "node_id_"
keys = [int(id.split(file_prefix)[-1], 16) for id in glob(f"{file_prefix}*")]


# simple function for pretty printing purposes
def format_key(value):
    return hex(value)[:7]


# some constants for plotting purposes
r = 2
rads = np.linspace(0, (2 * np.pi), 360)

# keyspace is the max value our SHA-1 hashes can hold
max_key_space = 2**160


def plot_graph_for_node(node_index: int):
    # create the matplotlib plot in polar coordinates for easy drawing
    _, ax = plt.subplots(subplot_kw={"projection": "polar"}, figsize=(10, 10))
    ax.set_theta_zero_location("N")
    ax.set_theta_direction(-1)

    ax.plot(rads, [r for _ in range(360)], color="black")

    # Compute each of the percentages for the keys based on the keyspace.
    # This is used in determining how far along the ring we need to draw
    # this node point for visualization.
    percentages = [float(key) / max_key_space for key in keys]

    ax.plot(0, r, "k.", markersize=15, markeredgecolor="black")
    for i, percentage in enumerate(percentages):
        theta = percentage * (2 * np.pi)
        ax.plot(theta, r, "c.", markersize=18, markeredgecolor="black")
        horiz = "right"
        prefix = ""
        suffix = ""

        # if we are drawing a node on the right side of the circle, justify
        # the text accordingly and give it a few spaces to look nicer
        if theta < np.pi:
            horiz = "left"
            prefix = "  "
        else:
            suffix = "  "

        # annotate this node point with the key hash
        ax.annotate(
            prefix + format_key(keys[i]) + suffix,
            xy=(theta, r),
            horizontalalignment=horiz,
            verticalalignment="center",
            fontsize=12,
        )

    # plot the lines connecting the finger tables
    for i in range(4):
        point = percentages[node_index] * 2 * np.pi
        fingers = [point, point + np.pi / 2**i]
        rs = [r, r]
        ax.plot(fingers, rs, "k,--", markersize=18, markeredgecolor="black")

    key_name = format_key(keys[node_index])
    ax.set_title(f"Chord Ring Finger Table For Node: {key_name}")
    plt.axis("off")
    plt.savefig(out_location / f"chord_ring_{key_name}.png")


for i in range(len(keys)):
    plot_graph_for_node(i)
