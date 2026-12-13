"""Cookbook fixture from aperturedb-applications, ca7d7e0e8c85c1fc2afa7329cec35ca1320f0423."""
from pandas import read_csv


if __name__ == "__main__":
    sheet_id = "1G1HPG3Dxx5W39OD6b74wMHvWupD7N-DLUbV7tD5owx8"
    sheet_url = ("https://docs.google.com/spreadsheets/d/"
                 f"{sheet_id}/gviz/tq?tqx=out:csv&sheet=")

    ingredient_columns = ["Name", "other_names", "category",
                          "subgroup", "macronutrient", "micronutrient"]
    ingredients = read_csv(f"{sheet_url}Ingredients").dropna(
        how="all", axis="columns")
    ingredients = ingredients[ingredient_columns]
    ingredients = ingredients.assign(EntityClass="Ingredient")

    ingredients = ingredients[["EntityClass"] + ingredient_columns]
    ingredients["constraint_Name"] = ingredients["Name"]
    ingredients.to_csv("ingredients.adb.csv", index=False)
    print("Written to ingredients.adb.csv")

    dishes = read_csv(f"{sheet_url}Dishes").dropna(how="all", axis="columns")
    dishes.insert(0, "url", dishes.pop("filename").apply(
        lambda x: f"https://raw.githubusercontent.com/aperture-data/aperturedb-applications/ca7d7e0e8c85c1fc2afa7329cec35ca1320f0423/images/{x}"))
    dishes["constraint_id"] = dishes["id"]
    dishes.to_csv("dishes.adb.csv", index=False)
    print("Written to dishes.adb.csv")

    di = read_csv(f"{sheet_url}Dish_Ingredients").dropna(
        how="all", axis="columns")
    joins = dishes[["id"]].merge(di, on="id", how="left").merge(
        ingredients, left_on="ingredient_name", right_on="Name")
    joins = joins.rename(
        columns={"id": "image:Images@id", "Name": "entity:Ingredient@Name"})
    joins = joins.assign(ConnectionClass="HasIngredient")
    joins["connection_id"] = joins.apply(
        lambda row: f"{row['image:Images@id']}_{row['entity:Ingredient@Name']}", axis=1)
    joins["constraint_connection_id"] = joins["connection_id"]
    joins = joins[['ConnectionClass', 'image:Images@id',
                   'entity:Ingredient@Name', "connection_id", "constraint_connection_id"]]
    joins.to_csv("dish_ingredients.adb.csv", index=False)
    print("Written to dish_ingredients.adb.csv")
