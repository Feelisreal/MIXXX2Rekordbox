# MIXXX2Rekordbox

> **This export function is developed further in Toolbox4Mixxx:**  
> <https://github.com/Feelisreal/mixxx-studio>
>
> Toolbox4Mixxx is the standalone successor. It replaces editing paths by hand in a Python script with a local app: automatic Mixxx database detection, a GUI, Rekordbox XML export and import with preview and backup, live next-track suggestions, library and playcount insights, database/settings backup and restore, library maintenance, genre crates, and a German/English interface. This repository remains available as the legacy script.


**Please Backup any important librarys before using (e.g. the Rekordbox Library and the MIXXX Library) as there is absolutely no warranty that this script works. It might mess up your library information on either side (allthough on the MIXXX side it actually just queries the DB and on the Rekordbox side you import the information manually and you can choose what to commit to your library, but better save then sorry)**

This is a small Python script that exports a MIXXX Library (From the SQLite DB) to an XML File that can be imported in Rekordbox

It is intended for Djays that use MIXXX as their main Djaying tool at home and want a quick and simple way to export their Library (including hotcues, Colorcoding, Playlists and Crates) to Pioneer Rekordbox so they can take all their work from MIXXX to the big stage and use it in Clubs and Venues on Pioneer Equipment.

With Python installed simply change the path to the SQLite Database in the extract_to_xml.py and execute it. This will generate an output.xml in the same folder that can be imported to recordbox.

