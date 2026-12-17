"""Dashboard des parties Lichess.

Point d'entrée : déclare les pages et les filtres communs de la barre latérale.
Chaque page est un fichier du dossier vues/ ; la page Entraînement utilise aussi
l'échiquier interactif du dossier board/. Les données viennent des agrégats que les
jobs Spark écrivent dans HDFS (/chess/analytics/dashboard), du flux Kafka pour le live,
et des API de HDFS et de Spark History pour la page sur le cluster.

Lancer : streamlit run app.py
"""
import streamlit as st

from common import SPEEDS, level_label

st.set_page_config(page_title="Lichess Analytics", page_icon="♟", layout="wide")

pages = {
    "": [
        st.Page("vues/entrainement.py", title="Entraînement", icon=":material/sports_esports:",
                url_path="entrainement"),
    ],
    "Analyse des parties": [
        st.Page("vues/vue_ensemble.py", title="Vue d'ensemble", icon="📊", default=True),
        st.Page("vues/ouvertures.py", title="Ouvertures", icon="📖"),
        st.Page("vues/niveau.py", title="Niveau des joueurs", icon="🎯"),
        st.Page("vues/temps.py", title="Gestion du temps", icon="⏱️"),
    ],
    "Temps réel": [
        st.Page("vues/live.py", title="Live & prédictions", icon="🔴"),
    ],
    "Technique": [
        st.Page("vues/cluster.py", title="Performance du cluster", icon="🖥️"),
    ],
}
page = st.navigation(pages)

# Met en avant le lien vers la page Entraînement dans le menu.
st.html("""
<style>
[data-testid="stSidebar"] a[href$="/entrainement"] {
    min-height: 3.25rem; gap: 0.875rem; padding: 0.75rem 1rem; margin-bottom: 0.75rem;
    border-radius: 0.75rem; background: #167849;
}
[data-testid="stSidebar"] a[href$="/entrainement"]:hover { background: #12653d; }
[data-testid="stSidebar"] a[href$="/entrainement"] span {
    color: white; font-size: 1.125rem; font-weight: 650;
}
</style>
""")

# Filtres communs : gardés d'une page à l'autre grâce à leur clé dans st.session_state.
with st.sidebar:
    st.markdown("### ♟ Lichess Analytics")
    st.multiselect("Cadences", SPEEDS, default=["Bullet", "Blitz", "Rapide", "Classique"],
                   key="speeds")
    st.select_slider("Niveau (Elo moyen des deux joueurs)",
                     options=list(range(600, 2600, 200)), value=(600, 2400),
                     format_func=level_label, key="levels")
    st.caption("Ces filtres s'appliquent aux pages Ouvertures, Niveau des joueurs "
               "et Gestion du temps.")

page.run()
