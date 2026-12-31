# Lightweight Application for Measuring Performance (LAMP)
LAMP is a collection of applications used to measure performance of the MBTA transit system.

## LAMP Applications:
* [Ingestion (Parquet Archiver)](src/lamp_py/ingestion/README.md)
* [Rail Performance Manager](src/lamp_py/performance_manager/README.md)
* [Bus Performance Manager](src/lamp_py/bus_performance_manager/README.md)
* [Tableau Publisher](src/lamp_py/tableau/README.md)
* [Lightswitch Catalog](src/lamp_py/publishing/README.md)

## Architecture

LAMP application architecture is managed and described using `Terraform` in the [MBTA Devops](https://github.com/mbta/devops) github repository. 

![Architecture Diagram](./architecture.jpg)

[Link](https://miro.com/app/board/uXjVOzXKW9s=/?share_link_id=356679616715) to Miro Diagram

# Getting Started with Local Development
## Prerequisites
Install these dependencies from `brew` and follow the installation output for any additional configuration.
- `colima`
    ```zsh
    brew install docker docker-compose colima
    colima start
    mkdir -p ${DOCKER_CONFIG:-"$HOME/.docker"}/cli-plugins
    ln -sfn /opt/homebrew/opt/docker-compose/bin/docker-compose ${DOCKER_CONFIG:-"$HOME/.docker"}/cli-plugins/docker-compose
    ```
- `asdf`
    ```zsh
    asdf plugin add python
    asdf plugin add direnv
    asdf plugin add poetry
    asdf install
    ```
    To configure `direnv`:
    1. Copy `.env.template` into `.env`
    2. [Hook](https://direnv.net/docs/hook.html) `direnv` into your shell
- `docker`
    - included with colima above, or:
    - 
        ```zsh
        brew install docker
        ```
- `docker-compose`
    - included with colima above, or:
    - 
        ```zsh
        brew install docker-compose
        ```
- `postgresql`
    ```zsh
    brew install postgresql
    ```
- `unixodbc`
   ```zsh
    brew install unixodbc
    ```

### AWS Access & AWS <-> Docker Setup

For GFTS-RT access (optional): 

In the base installation, LAMP provides access to performancedata.mbta.com.
A fuller featureset is available by connecting to the MBTA's internal S3 storage.

Make sure to associate the AWS Account with the [Lamp Team User Group](https://github.com/mbta/devops/blob/627ab870f51b4bb9967f0f45efaee679e4a7d195/terraform/restricted/iam-user-groups.tf#L204-L213) found in the MBTA devops terraform repository.

#### To set up AWS access for Docker containers:

1. Install `awscli` (one of two ways)
    1. official AWS install script: [AWS Docs](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html#getting-started-install-instructions)
    2. brew: `brew install awscli`
   
2. Configure 1Password to store your AWS credentials
    [Steps in Notion](https://app.notion.com/p/mbta-downtown-crossing/Storing-Access-Keys-Securely-in-1Password-b89310bc67784722a5a218500f34443d)

3. Create a personal `.env.aws` file with AWS credentials, stored in the 1Password config
    1. Set two environment variables based on the 1Password vault configuration:
    ```
    AWS_ACCESS_KEY_ID="op://${OP_VAULT_ID}$/${ITEM_NAME}/key_id"
    AWS_SECRET_ACCESS_KEY="op://${OP_VAULT_ID}$/${ITEM_NAME}/secret_key"
    ```

    * `OP_VAULT_ID` = the 1Password vault UUID where the AWS credentials are stored
        * right click on the Vault in the 1Password Desktop UI to get the Vault UUID
    * `ITEM_NAME` = the name of the 1Password credential Item
        * note: spaces are okay here
    * `key_id` and `secret_key` -> the names of the fields within the 1Password 
        * you may have given them different names when you set up the 1Password AWS credentials

    2. Save the `.env.aws` to the 1Password CLI config directory:
        * ex: `$HOME/.config/op`
        ```zsh
        mv .env.aws $HOME/.config/op
        ```

    Now you can pass AWS credentials to any process on the command line!
    ```zsh
    op run --env-file="$HOME/.config/op/.env.aws" -- <cmd>
    ```

4. Set up Docker Compose to receive AWS Credentials from 1Password
    
    General purpose command: `op run --env-file="$HOME/.config/op/.env.aws" -- docker compose <cmd>`
    

    1. Add alias to shell profile for shortcut (e.g. `~/.zshrc` file)

        ```zsh
        alias opdc='op run --env-file="$HOME/.config/op/.env.aws" -- docker compose'
        ```

        _Note: you can pick whatever shortcut name for the alias_

    2. Source shell profile to pick up alias

        ```zsh
        source ~/.zshrc
        ```

    3. Use the alias where you would normally use `docker compose`:
    
        e.g. the command `docker compose up postgres`
        becomes
        ```
        opdc up postgres
        ```


## `poetry` configuration
```zsh
poetry env use 3.12.3
poetry shell 
poetry lock
poetry install
```

## Check
If all this worked, you can run the following checks without errors.

1. Start up containers for local development
```zsh
# terminal 1
colima start -f
```

2. Run tests
```zsh
poetry shell
pytest -s
```

### GFTS-RT (optional)

3. Query a date range from s3
```zsh
python runners/run_query_s3_with_date_range.py
```

### Seed Metadata (optional)

```zsh
docker compose up seed_metadata
```

## Setting up for development in Notebooks

Notebook and dev dependencies are installed separately from the app dependencies. 

To install these:

```
poetry install --with investigation
poetry install --with dev
```

To check `dev` installed correctly, run the [CI checks](#continuous-integration).

To check `investigation` installed correctly:

```sh 
poetry run marimo edit 
```

# Developer Usage (Detailed)

## Microsoft SQL

The LAMP ingestion application has a Microsoft SQL Server datasource. To query the Microsoft SQL Server, on Linux, two pre-requisites are required.

1. Install the [Mirosoft ODBC 18 driver for SQL Server](https://learn.microsoft.com/en-us/sql/connect/odbc/linux-mac/installing-the-microsoft-odbc-driver-for-sql-server).
    1. For [Mac](https://learn.microsoft.com/en-us/sql/connect/odbc/linux-mac/install-microsoft-odbc-driver-sql-server-macos)
        1. Run ```brew tap```
            ```zsh
            brew tap microsoft/mssql-release https://github.com/Microsoft/homebrew-mssql-release
            ```
        2. `brew update`
        3. Then, `brew install` for the ODBC and sql tools: 
            ```zsh
            HOMEBREW_ACCEPT_EULA=Y brew install msodbcsql18 mssql-tools18
            ```
2. Configure `openssl` to allow TLS V1.0 connections.

## Environmental Variables

Project environmental variables are stored in [.env](.env) and managed for command line usage with `direnv`.

Using `direnv`, whenever a shell moves into any project directory, the environmental variables defined in [.env](.env) are loaded automagically. 

Additionally, [docker-compose.yml](docker-compose.yml) is configured to use [.env](.env), so that running containerized applications will load the same environmental variables.

## Continuous Integration

To ensure code quality, linting, type checking, static analysis and unit tests are automatically run via github actions when pull requests are opened. 

CI for LAMP python applications can be run locally, in the root project directory, with the following `poetry` commands:
```sh
# black for Formatting
poetry run black .

# mypy for Type Checking
poetry run mypy .

# pylint for Static Analysis
poetry run pylint src tests

# pytest for Unit Tests
poetry run pytest
```

## Continuous Deployment

Images for LAMP applications are hosted by AWS on the Elastic Container Registry (ECR). Updates to application images are pushed to ECR via automated github actions. 

LAMP applications are hosted by AWS and run on Elastic Container Service (ECS) instances. Deployment of LAMP applications, to ECS instances, occur via automated github actions.

## Running Locally

LAMP uses `docker` and `docker-compose` to run local instances of applications for development purposes. Please refer to the `README` page of invidiual applications for instructions. 
