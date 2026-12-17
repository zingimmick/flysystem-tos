<?php

declare(strict_types=1);

namespace Zing\Flysystem\Tos\Tests;

use League\Flysystem\FileAttributes;
use Tos\Model\ListedObject;
use Tos\Model\ListObjectsInput;
use Tos\Model\ListObjectsOutput;
use Tos\TosClient;
use Zing\Flysystem\Tos\TosAdapter;

/**
 * Reproduction for issue #1: listDirObjects() loses every page but the last.
 *
 * processObjects() uses array_map() and overwrites $result['objects'] on each
 * page, so the pages accumulated by the while-loop in listDirObjects() are
 * thrown away (even more directly than in OBS/OSS). Consequence: listContents()
 * returns only objects from the last page, and deleteDirectory() only deletes
 * keys from the last page.
 *
 * This test adds NO source changes. It is expected to FAIL on the current code
 * and PASS once processObjects() appends instead of overwriting.
 *
 * @internal
 */
final class PaginationResetTest extends TestCase
{
    /**
     * @var \Mockery\MockInterface&\Tos\TosClient
     */
    private $client;

    private TosAdapter $tosAdapter;

    protected function setUp(): void
    {
        parent::setUp();

        $this->client = \Mockery::mock(TosClient::class);
        $this->tosAdapter = new TosAdapter($this->client, 'test');
    }

    public function testListContentsReturnsObjectsFromEveryPage(): void
    {
        $owner = null;

        // Page 1 carries a next marker, so listDirObjects() must issue a
        // second request with marker='marker-1'.
        $firstPage = \Mockery::mock(ListObjectsOutput::class);
        $firstPage->shouldReceive('getNextMarker')->andReturn('marker-1');
        $firstPage->shouldReceive('getContents')->andReturn([
            new ListedObject('page1.txt', 1_622_443_952, 'etag1', 5, $owner, 'STANDARD'),
        ]);
        $firstPage->shouldReceive('getCommonPrefixes')->andReturn([]);

        $secondPage = \Mockery::mock(ListObjectsOutput::class);
        $secondPage->shouldReceive('getNextMarker')->andReturn('');
        $secondPage->shouldReceive('getContents')->andReturn([
            new ListedObject('page2.txt', 1_622_443_952, 'etag2', 6, $owner, 'STANDARD'),
        ]);
        $secondPage->shouldReceive('getCommonPrefixes')->andReturn([]);

        $this->client->shouldReceive('listObjects')
            ->once()
            ->withArgs([\Mockery::on(static function (ListObjectsInput $input): bool {
                return $input->getBucket() === 'test'
                    && $input->getPrefix() === ''
                    && $input->getMaxKeys() === 1000
                    && $input->getDelimiter() === ''
                    && $input->getMarker() === '';
            })])
            ->andReturn($firstPage);

        $this->client->shouldReceive('listObjects')
            ->once()
            ->withArgs([\Mockery::on(static function (ListObjectsInput $input): bool {
                return $input->getBucket() === 'test'
                    && $input->getPrefix() === ''
                    && $input->getMaxKeys() === 1000
                    && $input->getDelimiter() === ''
                    && $input->getMarker() === 'marker-1';
            })])
            ->andReturn($secondPage);

        $paths = [];
        foreach ($this->tosAdapter->listContents('', true) as $item) {
            if ($item instanceof FileAttributes) {
                $paths[] = $item->path();
            }
        }

        // Expected: ['page1.txt', 'page2.txt']
        // Current bug: processObjects() overwrites $result['objects'] on page 2,
        // so only ['page2.txt'] survives -> this assertion fails and reproduces #1.
        $this->assertSame(['page1.txt', 'page2.txt'], $paths);
    }
}
