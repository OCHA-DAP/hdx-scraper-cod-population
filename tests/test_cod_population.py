import csv
from os.path import join

from hdx.api.utilities.hdx_error_handler import HDXErrorHandler
from hdx.utilities.compare import assert_files_same
from hdx.utilities.downloader import Download
from hdx.utilities.path import temp_dir
from hdx.utilities.retriever import Retrieve

from hdx.scraper.cod_population.cod_population import CODPopulation


class TestCODPopulation:
    def test_cod_population(
        self, configuration, read_dataset, fixtures_dir, input_dir, config_dir
    ):
        with (
            HDXErrorHandler() as error_handler,
            temp_dir(
                "Test_cod_population",
                delete_on_success=True,
                delete_on_failure=False,
            ) as temp_folder,
            Download(user_agent="test") as downloader,
        ):
            retriever = Retrieve(
                downloader=downloader,
                fallback_dir=temp_folder,
                saved_dir=input_dir,
                temp_dir=temp_folder,
                save=False,
                use_saved=True,
            )
            cod_population = CODPopulation(
                configuration, retriever, temp_folder, error_handler
            )
            cod_population.download_country_data("CAF")
            cod_population.download_country_data("COD")
            cod_population.download_country_data("VCT")
            assert len(cod_population.data) == 4
            assert cod_population.data[0][0] == {
                "ISO3": "COD",
                "has_hrp": "Y",
                "in_gho": "Y",
                "admin_level": 0,
                "Country": "Democratic Republic of the Congo",
                "ADM1_PCODE": None,
                "ADM1_NAME": None,
                "ADM2_PCODE": None,
                "ADM2_NAME": None,
                "ADM3_PCODE": None,
                "ADM3_NAME": None,
                "ADM4_PCODE": None,
                "ADM4_NAME": None,
                "Population_group": "F_00_04",
                "Gender": "f",
                "Age_range": "0-4",
                "Age_min": 0,
                "Age_max": 4,
                "Population": 9853646,
                "Reference_year": 2020,
                "Source": "Health Zone population statistics developed by the DRC IM Working Group",
                "Contributor": "OCHA Democratic Republic of the Congo (DRC)",
                "dataset_hdx_id": "d1160fa9-1d58-4f96-9df5-edbff2e80895",
                "resource_hdx_id": "fa85e725-30c5-4f9a-aefc-2e8db0db36fa",
            }
            assert cod_population.data[1][0] == {
                "ISO3": "CAF",
                "has_hrp": "Y",
                "in_gho": "Y",
                "admin_level": 1,
                "Country": "Central African Republic",
                "ADM1_PCODE": "CF11",
                "ADM1_NAME": "Ombella M'Poko",
                "ADM2_PCODE": None,
                "ADM2_NAME": None,
                "ADM3_PCODE": None,
                "ADM3_NAME": None,
                "ADM4_PCODE": None,
                "ADM4_NAME": None,
                "Population_group": "T_TL",
                "Gender": "all",
                "Age_range": "all",
                "Age_min": None,
                "Age_max": None,
                "Population": 448465,
                "Reference_year": 2015,
                "Source": "General Census of Population and Housing, Census Office Central African Republic",
                "Contributor": "OCHA Central African Republic",
                "dataset_hdx_id": "d3600c4b-d93d-4ed0-b7b1-359a060b916a",
                "resource_hdx_id": "58403047-f30e-4719-94b0-8d6f7e0f6942",
            }
            assert cod_population.data[2][0] == {
                "ISO3": "CAF",
                "has_hrp": "Y",
                "in_gho": "Y",
                "admin_level": 2,
                "Country": "Central African Republic",
                "ADM1_PCODE": "CF22",
                "ADM1_NAME": "Nana Mambéré",
                "ADM2_PCODE": "CF224",
                "ADM2_NAME": "Abba",
                "ADM3_PCODE": None,
                "ADM3_NAME": None,
                "ADM4_PCODE": None,
                "ADM4_NAME": None,
                "Population_group": "T_TL",
                "Gender": "all",
                "Age_range": "all",
                "Age_min": None,
                "Age_max": None,
                "Population": 28016,
                "Reference_year": 2015,
                "Source": "General Census of Population and Housing, Census Office Central African Republic",
                "Contributor": "OCHA Central African Republic",
                "dataset_hdx_id": "d3600c4b-d93d-4ed0-b7b1-359a060b916a",
                "resource_hdx_id": "2b74b781-c889-4cb9-9624-418577809c1e",
            }
            assert cod_population.data[3][0] == {
                "ISO3": "CAF",
                "has_hrp": "Y",
                "in_gho": "Y",
                "admin_level": 3,
                "Country": "Central African Republic",
                "ADM1_PCODE": "CF11",
                "ADM1_NAME": "Ombella M'Poko",
                "ADM2_PCODE": "CF111",
                "ADM2_NAME": "Bimbo",
                "ADM3_PCODE": "CF1111",
                "ADM3_NAME": "Bimbo",
                "ADM4_PCODE": None,
                "ADM4_NAME": None,
                "Population_group": "T_TL",
                "Gender": "all",
                "Age_range": "all",
                "Age_min": None,
                "Age_max": None,
                "Population": 276042,
                "Reference_year": 2015,
                "Source": "General Census of Population and Housing, Census Office Central African Republic",
                "Contributor": "OCHA Central African Republic",
                "dataset_hdx_id": "d3600c4b-d93d-4ed0-b7b1-359a060b916a",
                "resource_hdx_id": "17c5c468-fb12-4114-8286-3feb2069ab0a",
            }
            assert cod_population.metadata == {
                "countries": ["CAF", "COD", "VCT"],
                "reference_year": {2020, 2022, 2015},
                "resource_ids": {
                    "CAF_1": "58403047-f30e-4719-94b0-8d6f7e0f6942",
                    "CAF_2": "2b74b781-c889-4cb9-9624-418577809c1e",
                    "CAF_3": "17c5c468-fb12-4114-8286-3feb2069ab0a",
                    "COD_0": "fa85e725-30c5-4f9a-aefc-2e8db0db36fa",
                    "COD_1": "44bafdcb-e234-4fa2-9d1a-278715384408",
                    "COD_2": "bf8edc01-c28a-470d-9720-cb2d9435dfdf",
                    "VCT": "fa36e701-91cd-4792-b11b-6a6326d4d4d4",
                },
                "resource_names": {
                    "CAF_1": "caf_admpop_adm1_2015_v2.csv",
                    "CAF_2": "caf_admpop_adm2_2015_v2.csv",
                    "CAF_3": "caf_admpop_adm3_2015_v2.csv",
                    "COD_0": "cod_admpop_adm0_2020.csv",
                    "COD_1": "cod_admpop_adm1_2020.csv",
                    "COD_2": "cod_admpop_adm2_2020.csv",
                    "VCT": "vct_admpop_2022.xlsx",
                },
            }

            dataset = cod_population.generate_dataset()
            assert dataset == {
                "name": "cod-ps-global",
                "title": "Global - Subnational Population Statistics",
                "groups": [{"name": "caf"}, {"name": "cod"}, {"name": "vct"}],
                "dataset_date": "[2015-01-01T00:00:00 TO 2022-12-31T23:59:59]",
                "cod_level": "cod-ps",
                "tags": [
                    {
                        "name": "baseline population",
                        "vocabulary_id": "b891512e-9516-4bf5-962a-7a289772a2a1",
                    },
                    {
                        "name": "gender and age disaggregated data-gadd",
                        "vocabulary_id": "b891512e-9516-4bf5-962a-7a289772a2a1",
                    },
                ],
            }

            resources = dataset.get_resources()
            assert len(resources) == 4
            for i in range(4):
                assert_files_same(
                    join("tests", "fixtures", f"cod_population_admin{i}.csv"),
                    join(temp_folder, f"cod_population_admin{i}.csv"),
                )

            hapi_dataset = cod_population.generate_hapi_dataset()
            assert hapi_dataset == {
                "name": "hdx-hapi-population",
                "title": "HDX HAPI - Geography & Infrastructure: Baseline Population",
                "groups": [{"name": "caf"}, {"name": "cod"}, {"name": "vct"}],
                "dataset_date": "[2015-01-01T00:00:00 TO 2022-12-31T23:59:59]",
                "tags": [
                    {
                        "name": "baseline population",
                        "vocabulary_id": "b891512e-9516-4bf5-962a-7a289772a2a1",
                    },
                    {
                        "name": "gender and age disaggregated data-gadd",
                        "vocabulary_id": "b891512e-9516-4bf5-962a-7a289772a2a1",
                    },
                ],
            }
            assert hapi_dataset.get_resources() == [
                {
                    "name": "Global Geography & Infrastructure: Baseline Population (HRP countries)",
                    "description": "Baseline Population data from HDX HAPI for HRP countries, please see [the documentation](https://hdx-hapi.readthedocs.io/en/latest/data_usage_guides/geography_and_infrastructure/#baseline-population) for more information",
                    "format": "csv",
                    "p_coded": True,
                },
                {
                    "name": "Global Geography & Infrastructure: Baseline Population (Non-HRP countries)",
                    "description": "Baseline Population data from HDX HAPI for non-HRP countries, please see [the documentation](https://hdx-hapi.readthedocs.io/en/latest/data_usage_guides/geography_and_infrastructure/#baseline-population) for more information",
                    "format": "csv",
                    "p_coded": True,
                },
            ]
            assert_files_same(
                join("tests", "fixtures", "hdx_hapi_population_global_hrp.csv"),
                join(temp_folder, "hdx_hapi_population_global_hrp.csv"),
            )
            assert_files_same(
                join(
                    "tests",
                    "fixtures",
                    "hdx_hapi_population_global_non_hrp.csv",
                ),
                join(temp_folder, "hdx_hapi_population_global_non_hrp.csv"),
            )

    def test_admin_matching(self, configuration, read_dataset, input_dir):
        """Test name mappings and countries which are matched on names or have no p-codes"""
        places = {
            ("MOZ", "MZ01", "Cabo Delgado", None, None): ("MOZ.002", ""),
            ("MOZ", "MZ08", "Inhambane", "MZ0810", "Maxixe"): (
                "MOZ.008",
                "MOZ.008.010",
            ),
            ("MLI", "ML09", "Bamako", "ML0901", "Bamako"): ("MLI.020", ""),
            ("URY", "UY12", "Rivera", None, None): ("URY.013", ""),
            ("JAM", "JM07", "Portland", None, None): ("JAM.005", ""),
            ("MRT", "MR01", "Hodh El Chargi", None, None): ("MRT.001", ""),
            ("PAK", "PK8", "Sindh", "PK804", "Hyderabad"): ("", ""),
            ("AZE", "AZ02", "Absheron", None, None): ("", ""),
            ("GHA", "GH10", "NORTHERN", None, "EAST GONJA"): ("", ""),
            ("MWI", "MW3", "Southern", "MW303", "Zomba City"): ("MWI.003", ""),
            ("SAU", "SA02", "Makkah", None, None): ("SAU.010", ""),
            ("BEN", "BJ02", "Atacora", "BJ0203", "Kobli"): ("BEN.002", "BEN.002.002"),
            ("COD", "CD72", "Lualaba", "CD7201", "Kolwezi"): ("COD.019", ""),
            ("GUF", "GF1", "Cayenne", None, None): ("", ""),
            ("GUF", "GF01", "Cayenne", "GF1304", "Kourou"): ("GUF.001", "GUF.001.002"),
            ("GUF", "GF01", "Cayenne", "GF1356", "Camopi"): ("GUF.003", "GUF.003.004"),
        }
        with (
            HDXErrorHandler() as error_handler,
            temp_dir("Test_cod_population_matching") as temp_folder,
            Download(user_agent="test") as downloader,
        ):
            retriever = Retrieve(
                downloader=downloader,
                fallback_dir=temp_folder,
                saved_dir=input_dir,
                temp_dir=temp_folder,
                save=False,
                use_saved=True,
            )
            cod_population = CODPopulation(
                configuration, retriever, temp_folder, error_handler
            )
            cod_population.data = {1: [], 2: []}
            for i, place in enumerate(places):
                iso3, adm1_pcode, adm1_name, adm2_pcode, adm2_name = place
                cod_population.data[2 if adm2_name else 1].append(
                    {
                        "ISO3": iso3,
                        "has_hrp": "N",
                        "in_gho": "N",
                        "ADM1_PCODE": adm1_pcode,
                        "ADM1_NAME": adm1_name,
                        "ADM2_PCODE": adm2_pcode,
                        "ADM2_NAME": adm2_name,
                        "Gender": "all",
                        "Age_range": "all",
                        "Age_min": None,
                        "Age_max": None,
                        "Population": i,
                        "Reference_year": 2020,
                        "dataset_hdx_id": "",
                        "resource_hdx_id": "",
                    }
                )
            cod_population.metadata["countries"] = ["CAF"]
            cod_population.metadata["reference_year"] = {2020}
            cod_population.generate_hapi_dataset()

            path = join(temp_folder, "hdx_hapi_population_global_non_hrp.csv")
            with open(path, encoding="utf-8-sig") as f:
                codes = {
                    int(row["population"]): (row["admin1_code"], row["admin2_code"])
                    for row in csv.DictReader(f)
                }
            assert [codes[i] for i in range(len(places))] == list(places.values())

            for i, admin in enumerate(cod_population._admins):
                mappings = configuration["admin_name_mappings"][i + 1]
                for key, pcode in mappings.items():
                    assert pcode in admin.pcode_to_name, key
                    assert admin.pcode_to_iso3[pcode] == key[:3]
