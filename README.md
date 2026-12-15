# bfx-facs-db-mongo

MongoDB facility for `bfx-svc-boot-js` workers. It connects to MongoDB with the native [mongodb](https://github.com/mongodb/node-mongodb-native) driver when the worker starts and gives the worker the client and the database.

## Install

```sh
npm install git+https://github.com/bitfinexcom/bfx-facs-db-mongo.git#feature/mongodb-v7-driver
```

The Git install above selects the branch that uses version 7 of the MongoDB driver.

## Usage

Register the facility in the worker's `init()` and use it after the facilities have started. The sample shows only the parts of a worker class that use the facility:

```js
const WrkBase = require('@bitfinex/bfx-wrk-base')
const async = require('async')

class MyWorker extends WrkBase {
  init () {
    super.init()

    this.setInitFacs([
      ['fac', '@bitfinex/bfx-facs-db-mongo', 'm0', 'm0', {
        createIndexes: [
          { collection: 'users', spec: { email: 1 }, opts: { unique: true } }
        ]
      }, 0]
    ])
  }

  _start (cb) {
    async.series([
      next => { super._start(next) },
      async () => {
        const users = this.dbMongo_m0.db.collection('users')
        const user = await users.findOne({ email: 'user@example.com' })
        console.log(user)
      }
    ], cb)
  }
}
```

The third item of the `setInitFacs` entry selects the section of the config file, the fourth is the label. The facility is available on the worker as `dbMongo_<label>`.

### Facility options

Passed as the options object in `setInitFacs`.

| Option | Description |
|---|---|
| `createIndexes` | List of indexes to create when the facility starts. Each item is `{ collection, spec, opts, flags }`: the collection name, the index keys and the optional options of the driver's `createIndex`. The `background` option is set to `true` unless `flags.forceForeground` is `true`. Each item needs a `collection` string and a plain object `spec`, otherwise the facility fails to start. |
| `mongoUri` | Connection string. It replaces the connection keys of the config file in the same way as `uri`. The config section is still needed, `database` is read from it. |

### Configuration

The facility reads its section from the worker's `config/facs/db-mongo.config.json`. Use `uri` to supply a full connection string. This example connects to a local server without authentication.

```json
{
  "m0": {
    "uri": "mongodb://127.0.0.1:27017",
    "database": "app"
  }
}
```

You can also supply the host, port and credentials separately.

```json
{
  "m0": {
    "host": "127.0.0.1",
    "port": 27017,
    "user": "app",
    "password": "secret",
    "database": "app",
    "authSource": "admin"
  }
}
```

For an SRV connection with separate credentials, set `srv` to `true`.

```json
{
  "m0": {
    "host": "cluster0.example.mongodb.net",
    "srv": true,
    "user": "app",
    "password": "secret",
    "database": "app",
    "authSource": "admin"
  }
}
```

| Key | Description |
|---|---|
| `host`, `port` | Address of the MongoDB server. `port` is not used with `srv`. |
| `srv` | Set `true` to connect with a `mongodb+srv://` connection string. |
| `user`, `password` | Credentials for a connection configured with `host`. The facility percent-encodes them when it builds the connection string. Without `user` the connection is not authenticated. |
| `database` | Database the facility opens as `db`. |
| `authSource` | Database the user is authenticated against. |
| `rs` | Name of the replica set. |
| `maxPoolSize` | Maximum number of connections in the pool, `150` by default. |
| `socketTimeoutMS` | Socket timeout of the driver in ms. |
| `uri` | Full connection string. It is used as is, and of the other keys only `database` is read. |

The config can also be a `.js` file that exports the same object, for example to take the connection string from the environment:

```js
module.exports = {
  m0: {
    uri: process.env.MONGO_URI,
    database: process.env.MONGO_DATABASE
  }
}
```

A file can be prefixed with the `--env` of the worker. The first file that exists is used, in this order: `<env>.db-mongo.config.json`, `db-mongo.config.json`, `<env>.db-mongo.config.js`, `db-mongo.config.js`.

## Properties and Methods

| Member | Description |
|---|---|
| `cli` | The connected `MongoClient`. It is closed when the facility stops. |
| `db` | The `Db` of the configured `database`. |
| `conf` | The config section the facility was started with. |
| `getDriver()` | Returns the `mongodb` module, for its classes and constants such as `ReadPreference`. |
| `getObjectID(id)` | Returns a new `ObjectId` of the driver for `id`. |
