cadctap 
========

.. image:: https://img.shields.io/pypi/v/cadctap.svg
    :target: https://pypi.python.org/pypi/cadctap

Canadian Astronomy Data Centre - TAP access

client for interacting with catalog Web services hosted at the Canadian
Astronomy Data Centre

YouCat from the command line
----------------------------

YouCat (= Your Catalog) is a database service that lets you create and share tables.
The tables are accessible over the Table Access Protocol (TAP) at
https://ws-uv.canfar.net/youcat.

The notebook `Youcat API cookbook <cadctap/Youcat_API_cookbook.ipynb>`__ shows accessing the database using the client (and more).

This document lists down its usage using command line. 

Installation
~~~~~~~~~~~~

.. code-block:: bash

    pip install cadctap cadcutils

Check it worked:

.. code-block:: bash

    cadc-tap --help

To do anything other than read public tables you need a CADC certificate:

.. code-block:: bash

    cadc-get-cert -u <canfar_username>

It asks for your password and saves the certificate to ``~/.ssl/cadcproxy.pem``, where
``cadc-tap`` finds it automatically. Certificates expire, so if commands start failing
with confusing connection or SSL errors, renew it first.

``cadc-tap`` talks to YouCat by default, so none of the commands below need to name
the service.

Get a schema first
~~~~~~~~~~~~~~~~~~

Your tables live inside a schema, e.g. ``CanDIAPL``. You probably cannot create a schema
yourself. Email support@canfar.net describing the project and a rough size estimate;
turnaround is usually 1-2 working days.

The commands
~~~~~~~~~~~~

.. list-table::
    :header-rows: 1
    :widths: 30 70

    * - Command
      - What it does
    * - ``cadc-tap schema``
      - List schemas, tables and columns
    * - ``cadc-tap create``
      - Create a table
    * - ``cadc-tap load``
      - Add rows to a table
    * - ``cadc-tap index``
      - Index a column to speed up queries
    * - ``cadc-tap query``
      - Run an ADQL query
    * - ``cadc-tap permission``
      - Control who can read and write
    * - ``cadc-tap delete``
      - Delete a table

Each one takes ``-h`` for its own options.

Create a table
~~~~~~~~~~~~~~

The columns are described in a VOSI table file. The ``<name>`` element is required.

.. code-block:: bash

    cadc-tap create CanDIAPL.Gala_testing Gala_testing.xml

A minimal ``Gala_testing.xml``:

.. code-block:: xml

    <vosi:table xmlns:vosi="http://www.ivoa.net/xml/VOSITables/v1.0"
                xmlns:vs="http://www.ivoa.net/xml/VODataService/v1.1"
                xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">
      <name>CanDIAPL.Gala_testing</name>
      <description>Test table for Gala</description>
      <column>
        <name>source_name</name>
        <description>Source designation</description>
        <dataType xsi:type="vs:VOTableType" arraysize="128*">char</dataType>
      </column>
      <column>
        <name>ra</name>
        <description>Right ascension (ICRS)</description>
        <unit>deg</unit>
        <ucd>pos.eq.ra;meta.main</ucd>
        <dataType xsi:type="vs:VOTableType">double</dataType>
      </column>
    </vosi:table>

Descriptions and UCDs are optional but worth filling in: they show up as tooltips in
tools like `topcat <https://www.star.bris.ac.uk/~mbt/topcat/>`_, and UCDs let those tools
recognise which columns are coordinates.

You can also create from a VOTable file, which inserts any rows it contains:

.. code-block:: bash

    cadc-tap create -f VOTable CanDIAPL.Gala_testing Gala_testing.vot

A quick way to get a VOTable template is to query an existing table for no rows:

.. code-block:: bash

    cadc-tap query -f votable "SELECT TOP 0 * FROM CanDIAPL.Gala_testing" > sample.vot

Once created, the columns and their types are fixed. See "What you cannot do" below.

Load rows
~~~~~~~~~

``load`` appends rows to a table that already exists. The default format is TSV, and
CSV and TSV files need a header row of column names.

.. code-block:: bash

    cadc-tap load -f csv CanDIAPL.Gala_testing rows_30.csv
    cadc-tap load CanDIAPL.Gala_testing rows.tsv
    cadc-tap load -f FITSTable CanDIAPL.Gala_testing rows.fits

An example ``rows_30.csv``:

.. code-block:: text

    ra,dec,obs_time,source_name,telescope
    10.684708,41.268750,2026-11-25T00:14:02.000,M31,CFHT
    23.462100,30.659942,2026-11-25T00:38:17.000,M33,Subaru

The service replies ``Inserted N rows to table CanDIAPL.Gala_testing``.

For a large catalogue, split it into chunks of roughly 10000 rows and load them one at
a time. Smaller chunks waste time on per-call overhead; larger ones mean a single
network error loses a lot of work. Keep a log of which files loaded successfully.

Index a column
~~~~~~~~~~~~~~

Indexes make queries on a column much faster. Index anything you expect to filter or
search on regularly, especially ``ra`` and ``dec``.

.. code-block:: bash

    cadc-tap index CanDIAPL.Gala_testing source_name

A unique index also stops the same row being inserted twice:

.. code-block:: bash

    cadc-tap index -U CanDIAPL.Gala_testing source_name

Indexing an already-indexed column fails. You can index before or after loading:
indexing afterwards makes the load faster, but a unique index created *beforehand*
protects you from duplicate rows during the load.

Query
~~~~~

``query`` runs a synchronous ADQL query and prints TSV to your terminal.
``-f`` picks the format (``tsv``, ``csv``, ``VOTable``), ``-m`` limits rows, ``-o`` writes a file.

.. code-block:: bash

    cadc-tap query "SELECT TOP 10 * FROM CanDIAPL.Gala_testing"
    cadc-tap query "SELECT COUNT(*) FROM CanDIAPL.Gala_testing"

A cone search:

.. code-block:: bash

    cadc-tap query "SELECT source_name, ra, dec FROM CanDIAPL.Gala_testing \
      WHERE 1=CONTAINS(POINT('ICRS', ra, dec), CIRCLE('ICRS', 204.2538, -29.8657, 15.0))"

Save the result:

.. code-block:: bash

    cadc-tap query -f VOTable -o out.xml "SELECT * FROM CanDIAPL.Gala_testing"

Read it anonymously, if the table is public:

.. code-block:: bash

    cadc-tap query -a "SELECT TOP 10 * FROM CanDIAPL.Gala_testing"

Those first two queries are also the best check after a load: the columns should be the
ones you defined, and the count should match what you loaded.

``cadc-tap query`` is synchronous only, with a default timeout of 2 minutes
(``--timeout``, in minutes). For long jobs use the Python clients, which can submit
asynchronous jobs.

Inspect what exists
~~~~~~~~~~~~~~~~~~~

.. code-block:: bash

    cadc-tap schema                              # every schema and its tables
    cadc-tap schema CanDIAPL                     # tables in one schema
    cadc-tap schema CanDIAPL.Gala_testing        # columns, types, which are indexed

With a certificate, naming a schema or table also prints its permissions. If the
service will not reveal them you get ``Permissions - Available to owners only``.

Permissions
~~~~~~~~~~~

A new table is private to you. The mode is ``(o|g|og)(+|-)(r|w|rw)``, where ``o`` is
everybody and ``g`` is a group.

.. code-block:: bash

    cadc-tap permission o+r CanDIAPL.Gala_testing                     # world-readable
    cadc-tap permission o-r CanDIAPL.Gala_testing                     # undo that
    cadc-tap permission g+r CanDIAPL.Gala_testing CanDIAPL-YouCat-RW  # group can read
    cadc-tap permission g+w CanDIAPL.Gala_testing CanDIAPL-YouCat-RW  # group can write

Group names are short names; they are stored as ``ivo://cadc.nrc.ca/gms?<name>``.
The same modes work on a schema. Check the result with ``cadc-tap schema``.

Only the schema owner can change schema permissions, and only the schema owner or the
table owner can change a table's. Being in the read-write group is not enough.

Delete a table
~~~~~~~~~~~~~~

This drops the table and all its rows. You are asked to type ``yes``.

.. code-block:: bash

    cadc-tap delete CanDIAPL.Gala_testing

What you cannot do
~~~~~~~~~~~~~~~~~~

- **Delete individual rows.** There is no command for it.
- **Add, remove or retype a column.** The only route is to delete the table and create
  it again with the new definition, then reload the rows.
- **Edit rows in place.** Loading appends.

So it is worth getting the column definitions right before loading a large catalogue.
YouCat is built for tables that are written once and read often, not for data that
changes frequently.

Going further
~~~~~~~~~~~~~

- The Python clients (``cadctap``, ``pyvo``, ``astroquery``) do everything above and also
  support asynchronous queries. See `Youcat API cookbook <notebooks/Youcat_API_cookbook.ipynb>`__.
- `YouCat API documentation <https://ws-uv.canfar.net/youcat/>`_ for the raw HTTP calls,
  including asynchronous queries and Parquet output.
- `cadc-tap source <https://github.com/opencadc/cadctools/tree/main/cadctap>`_
