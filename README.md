# Make sure you have run Redis in Docker

# Install packages

```
pip install -r requirements.txt
```

# Run the engine

```
python -m engine.local_worker
```

# Run the trigger

```
python engine/simulator.py --trigger DailyTrigger
```

# Note:

-   Fake API response, you can un-comment them in engine/handlers/base.py:

    -   handler_callapi_image_analyze

    -   handler_callapi_text_analyze

-   Read only 2 excel rows for test, you can change this in engine/handlers/base.py:

    -   handler_datatransform_excel_read
