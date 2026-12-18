<?php

namespace DreamFactory\Core\Databricks\Tests;

use DreamFactory\Core\Databricks\Config\DatabricksConfig;
use DreamFactory\Core\Databricks\Database\Connectors\DatabricksConnector;
use DreamFactory\Core\Databricks\Services\DatabricksService;
use DreamFactory\Core\Exceptions\ServiceUnavailableException;
use Illuminate\Config\Repository;
use Illuminate\Container\Container;
use Illuminate\Support\Facades\Facade;
use Illuminate\Support\Facades\Log;
use PHPUnit\Framework\TestCase;

/**
 * Databricks connection values while DF_SCRIPTING_DISABLE turns off all scripting.
 */
class ConnectionValueSettingTest extends TestCase
{
    /** @var Container|null */
    protected $previous;

    protected function setUp(): void
    {
        parent::setUp();

        $this->previous = Container::getInstance();
        $app = new Container();
        Container::setInstance($app);
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication($app);
        $app->instance('config', new Repository(['df' => ['scripting' => ['disable' => null]]]));
        $app->instance('log', new class {
            public function __call($name, $arguments)
            {
            }
        });
        if (!class_exists('Log')) {
            class_alias(Log::class, 'Log');
        }
    }

    protected function tearDown(): void
    {
        Facade::clearResolvedInstances();
        Facade::setFacadeApplication(null);
        Container::setInstance($this->previous);

        parent::tearDown();
    }

    protected function config(array $values)
    {
        return array_merge(
            ['host' => 'adb-1.azuredatabricks.net', 'http_path' => '/sql/1.0/warehouses/abc', 'token' => 'dapi123'],
            $values
        );
    }

    protected function assertRefused(callable $call, $field)
    {
        try {
            $call();
            $this->fail("refused: $field");
        } catch (ServiceUnavailableException $ex) {
            $this->assertStringStartsWith("An ODBC connection value ($field)", $ex->getMessage());
        }
    }

    public function testValuesUnchangedUnlessAllScriptingIsDisabled()
    {
        foreach ([null, 'nodejs', 'no'] as $setting) {
            config(['df.scripting.disable' => $setting]);
            $config = $this->config(['host' => 'h;Driver=/var/tmp/driver.so']);
            DatabricksService::adaptConfig($config);
            $this->assertSame('h;Driver=/var/tmp/driver.so', $config['host']);

            $model = new DatabricksConfig($this->config(['http_path' => '/p;x=1']));
            $this->assertTrue($model->validate($model->getAttributes()));
        }
    }

    public function testValuesThatChangeTheConnectionStringWhenAllScriptingIsDisabled()
    {
        config(['df.scripting.disable' => 'all']);

        $config = $this->config([]);
        DatabricksService::adaptConfig($config);
        $this->assertSame('dapi123', $config['options']['token']);

        foreach (['host', 'port', 'http_path', 'token'] as $field) {
            $config = $this->config([$field => "x;Driver=/var/tmp/driver.so"]);
            $this->assertRefused(fn() => DatabricksService::adaptConfig($config), $field);

            $model = new DatabricksConfig($this->config([$field => "x}\ny"]));
            $this->assertRefused(fn() => $model->validate($model->getAttributes()), $field);
        }

        $model = new DatabricksConfig($this->config(['token' => '{databricks_token}']));
        $this->assertTrue($model->validate($model->getAttributes()));
    }

    public function testConnectionUsesTheDriverOfTheConnectionString()
    {
        if (!is_readable(DatabricksConnector::DRIVER_PATH)) {
            $this->markTestSkipped('The Simba Spark ODBC driver is not installed');
        }
        $config = $this->config(['options' => ['driver_path' => '/nonexistent/other-driver.so']]);

        // the configured driver_path is not read; the next check is the token
        $this->expectExceptionMessage('Databricks authentication token is required');
        (new DatabricksConnector())->createConnection('odbc:Driver=' . DatabricksConnector::DRIVER_PATH, $config, []);
    }
}
