"""GM v1.0 sporting rules. Pathway codes are evidence identifiers."""

VERSION = "1.0"
REQUIRED_NORMS = 3
NORMS = {
    "ASC": ("Ascendancy", "Generational dominance", {
        "first": "First in three seasons",
        "consecutive_top_three": "Top three in five consecutive seasons",
        "top_three": "Top three in seven seasons",
    }),
    "STD": ("Standard", "Sustained elite performance", {
        "top_ten": "Top ten in seven seasons",
    }),
    "CON": ("Conqueror", "Postseason dominance", {
        "elite_run": "Elite in at least 86.5% of a qualifying playoff run",
    }),
    "SOV": ("Sovereign", "MVP recognition", {
        "two_mvp": "Two MVPs",
        "mvp_and_top_five": "One MVP and three additional top-five finishes",
        "top_three": "Five top-three MVP finishes",
    }),
    "SCR": ("Scoring Crown", "Scoring supremacy", {
        "three_titles": "Three scoring titles",
        "top_three": "Top three in eight seasons",
        "titles_and_top_five": "Two titles and five additional top-five finishes",
    }),
    "ARC": ("Architect", "Playmaking supremacy", {
        "two_titles": "Two assists titles",
        "top_three": "Top three in six seasons",
    }),
    "BAS": ("Bastion", "Defensive supremacy", {
        "two_dpoy": "Two Defensive Player of the Year awards",
        "five_first_defense": "Five All-Defensive First Team selections",
        "top_five_impact": "Top-five defensive impact in six seasons",
    }),
    "CNS": ("Consensus", "All-NBA recognition", {
        "eight_and_four": "Eight All-NBA selections including four First Team",
        "ten": "Ten All-NBA selections",
        "six_consecutive": "Six consecutive selections including three First Team",
    }),
    "CMP": ("Complete Player", "Two-way excellence", {
        "simultaneous_top_ten": "Top ten on both sides in five of the same seasons",
    }),
    "EAN": ("Extraordinary Achievement", "Historically exceptional accomplishment", {
        "extraordinary": "EAS ≥95, rarity ≥95, impact ≥98, sustained excellence ≥80",
    }),
}
